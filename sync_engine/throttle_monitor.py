"""
sync_engine.throttle_monitor
───────────────────────────────
Layer L4 — Orchestration: periodic gate-monitor loop.
MPSAS_Section4_Split_Developer_Guide.docx, Section 4A
("Integration & Safety Net" — original guide §4.1-4.3).

This is the module janitor.py/reconciliation.py's own docstrings pointed
to as "Section 4's job": the periodic background thread that owns

  * per-tick evaluate() calls for the three local AIMD gates (0/1/2 —
    admission/bandwidth/disk_io, gate.py + state.LOCAL_GATES),
  * Gate 4's derivation (min(gate0, gate1, gate2, fleet_lease)), and
  * the Section 3 fleet-lease/cooldown/heartbeat checks (fleet_client.py) —

exactly the three things listed in guide 4A.1.

Layer rule (MODULARIZATION.md): L4, alongside janitor.py and
reconciliation.py. May import L0-L3 (config, utils, gate, state,
firebase_client, fleet_client). Nothing above it may import it except the
process-start wiring (threads.py-equivalent) that decides whether to call
start_monitor() at all.

── Pattern this module follows (guide 4A.1) ────────────────────────────────
  janitor.py       -- periodic maintenance pass, ServerThreadManager owns
                       the thread + interval + threading.Event stop signal.
  reconciliation.py -- periodic ground-truth check independent of events.
  throttle_monitor.py (this module) -- periodic re-evaluation pass, same
                       cadence style as janitor, independent of transfer
                       events the same way reconciliation is independent
                       of them.

── Inert-by-default discipline (guide, end of 4A) ──────────────────────────
Nothing in this release calls start_monitor() automatically — same "land
the code, don't flip it on for real traffic until it's tested" pattern
v25.1-v25.3 used for gate.py/calibration.py/fleet_client.py. Section 4B
is expected to call start_monitor() explicitly from a test harness against
real hardware; wiring it into the app's normal startup path (threads.py)
is a 4C rollout step (guide 4C.1, step 3 "Wire Gates 0-3 via
throttle_monitor.py"), not this module's job.

report_chunk_result() and record_file_completed() are separately inert:
both are no-ops whenever their target gate/counter hasn't been populated
yet (i.e. whenever start_monitor() hasn't run), so wiring the *call sites*
into sync_ops.py/apply_ops.py in this same release adds no observable
behavior change by itself — only starting the monitor thread does.

── JUDGMENT CALLS flagged for review ───────────────────────────────────────
1. guide 4A.2 says "Replace the static DYNAMIC_MAX_LANES import in
   transfer.py with a live read of throttle_monitor.get_gate4_limit(),
   used to size TRANSFER_SEMAPHORE / the executor." In the actual code,
   TRANSFER_SEMAPHORE/DYNAMIC_MAX_LANES are owned by state.py, not
   transfer.py (transfer.py is purely the Firebase Transfer-index module —
   no semaphore reference exists there to replace). This implementation
   wires the live value in at its actual owning layer instead: state.py
   gets a new resize_transfer_semaphore() (L1, same file that already owns
   TRANSFER_SEMAPHORE/_current_lanes/_lane_lock), and this module calls it
   once per tick with get_gate4_limit()'s value. Net effect matches the
   guide's intent (Gate 4's derived value sizes the real thread pool);
   only the file that performs the resize differs from the guide's text.
2. Per-chunk gate reporting (4A.2's "sync_ops.py and apply_ops.py report
   per-chunk success/failure and latency ... via a small reporting call")
   doesn't specify which of Gate 0/1/2 each file's chunks should report
   into. sync_ops.py (upload, network-bound) reports into "bandwidth";
   apply_ops.py (download + local disk write) reports into "disk_io".
   Gate 0 (admission) is already fed by state._adjust_velocity() from
   Section 2 — not duplicated here.
   A second, related judgment call: report_chunk_result() and
   record_file_completed() are actually IMPLEMENTED in state.py (L1),
   not here, and just re-exported from this module. sync_ops.py/
   apply_ops.py are L3 — MODULARIZATION.md's layering rule (also restated
   in sync_engine_developer_guide.docx) is strictly upward-only (a layer
   may import anything BELOW it, never above), so an L3 module literally
   cannot import this L4 module without breaking that rule. state.py
   already owns LOCAL_GATES, so it's the natural home for the function
   that writes into it.
3. BASELINE_MBPS_LARGE (guide 4A.3 CAUTION box: "track two separate
   baselines") originally had no guide-specified number and shipped as an
   explicit TODO(4B) constant (`= None`) rather than a silently-guessed
   number. Section 5C‑ii (below) replaces that placeholder with a real,
   per-device, live-combined reading — see that section's docstring block.

CAUTION (guide 4A.3 box, verbatim intent) — do not blend the small-file
baseline and the huge-payload baseline into one number. This module keeps
BASELINE_FILES_PER_HOUR and BASELINE_MBPS_LARGE as two separate constants
and picks between them per _select_active_baseline() below; never averages
or otherwise combines them.

── Section 5B (v25.5B, superseded below by 5B‑ii) — Units Correctness &
   Lane Derivation ─────────────────────────────────────────────────────
Companion: MPSAS_Section5_RootCause_Developer_Guide.docx, Section 5B. Root
cause: _run_tick() collected admission.evaluate() (a COUNT), bandwidth.
evaluate() (Mbps — a RATE), and disk_io.evaluate() (MB/s — a different
RATE) into one list and took min(local_limits) as if all three were the
same kind of number. The resulting "6" looked plausible purely by
coincidence — a real link at 0.8 MB/s and a units error produced a number
in the same rough range a sane lane count would be. Change the link speed
and the coincidence stops holding.

Root-cause fix (still in force): every RATE is converted to a lane COUNT
at the source before it goes anywhere near a min(). admission is
explicitly excluded from conversion — its raw value is already a count
(5B.5/5F caution #108: "do not fix this later" by routing it through the
rate conversion too). The receiving variable is named
local_limits_as_lane_counts, not local_limits, deliberately — 5F
consolidated caution #105 asks that the name make a future edit that
skips conversion "look wrong on sight."

This section changes ONLY how the three local gate readings are combined
into local_derived. It does not touch calibration.py (5A, already shipped),
does not add the large-payload pool or BASELINE_MBPS_LARGE (5C), does not
add requeue or enforcement (5D), and does not touch fleet_client.py (5E).

── Section 5B‑ii (v25.5B‑ii) — Dynamic BDP-Based Lane Derivation
   (regression fix for 5B) ──────────────────────────────────────────────
Companion: MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx.
5B's rate->lane conversion (above) was correct in shape but wrong in
substance: gate.rate_to_lanes() derived a lane count from CHUNK_SIZE
(fixed 10MB) and config.target_seconds_per_chunk() (a fixed ~70% of a
gate's static latency_threshold_ms, ~3.5s) — both HAND-PICKED, neither a
live measurement. A device needed >= ~22.9 Mbps of real bandwidth just to
clear 1.0 lane; below that (a normal upload speed for most real
connections) the formula floored TRANSFER_SEMAPHORE at 1 permit
regardless of the admission ceiling, and a device stuck at 1 permit can't
generate completions fast enough to fill the AIMD window that would
otherwise let it climb back up — a self-reinforcing cold start with no
built-in exit. This traced back to 5B, not to 5C‑i's pool split, and was
found by the real-hardware retest 5C‑i.3/5C‑ii.3 mandate.

Root-cause fix: gate.rate_to_lanes() and config.target_seconds_per_chunk()
are REMOVED and replaced by gate.bdp_lanes() — the standard
Bandwidth-Delay Product / Little's Law formula, using ONLY live
measurements: a gate's current rate reading (converted to bytes/sec via
gate.rate_to_bytes_per_sec()) and that SAME gate's own live rolling p95
latency (gate.Gate.current_p95_latency_seconds() — exposed as a readable
attribute, refreshed every evaluate() call). No hand-picked time budget
remains anywhere in the formula. Both call sites below (this module's
small-pool derivation in _run_tick(), and _derive_large_payload_pool_
target()'s large-pool derivation) call the SAME gate.bdp_lanes() — 5B‑ii's
structural point: one lane-derivation function, every pool, so the next
pool added inherits the fix automatically instead of re-introducing the
bug a third time. A calibration-seeded bootstrap (gate.Gate.seed_
bootstrap(), called from calibration.py) closes the cold-start deadlock
by giving current_p95_latency_seconds() a real value before the rolling
window has enough live samples to produce one itself.

── Section 5C‑ii (v25.5C‑ii) — Real Baseline & Rolling Corroboration ──────
Companion: MPSAS_Section5C_Split_Developer_Guide.docx, Section 5C‑ii. Root
cause: BASELINE_MBPS_LARGE was `None`, so check_mbps_floor()'s huge-payload
branch returned "not triggered" unconditionally — a safety net that was
wired but structurally incapable of ever firing (see calibration.py's own
5C‑ii docstring block for the full root-cause writeup; that module is
where the actual measurement now happens).

This module's part of the fix is narrow by design — the guide scopes
this sub-section's throttle_monitor.py involvement to "read-only
reference, to confirm check_throughput_floor's call site; no sizing
logic changes here." That constraint is honored in full for concurrency/
pool sizing: local_derived, gate4, resize_transfer_semaphore(), and every
lane/semaphore computation in _run_tick() below are byte-for-byte
unchanged by this section. The one thing that could NOT be left
untouched is the BASELINE_MBPS_LARGE constant itself — leaving it as a
permanent `None` would mean the deliverable ("the large-payload branch
can now trigger") never actually lands, since this file is where that
branch lives. That edit is the smallest one that closes the gap:

  - BASELINE_MBPS_LARGE the hardcoded `None` constant is gone. In its
    place, _current_baseline_mbps_large() computes a live value every
    tick by combining two independent sources (5C‑ii.2 bullet 4 — "use
    whichever ... is more conservative"):
      1. The fresh per-device calibration reading
         (state.get_local_baseline_mbps_large() — calibration.py
         recomputes this every process start, never carries it over
         from a previous boot).
      2. A rolling learned baseline computed from this run's own real
         large-transfer traffic over the trailing
         config.ROLLING_LARGE_BASELINE_WINDOW_SECONDS (30-60 minutes;
         5C‑ii.2 bullet 3) — reusing _rolling_window_stats() below with a
         longer window than the 30s tick-level window it's normally
         called with, rather than building a second rolling-average
         mechanism next to state.py's existing completion deques.
    "More conservative" follows this module's and calibration.py's
    existing convention throughout: the LOWER of the two candidate
    numbers, so a device whose calibration run happened to look faster
    than what real traffic actually sustains (or vice versa) doesn't
    make the safety net cry wolf in either direction.
  - check_mbps_floor() takes the baseline as a parameter now
    (`baseline_mbps_large`) instead of reading the old module-global
    directly — same not-triggered/unchanged-counter behavior as before
    whenever no baseline is available yet (device hasn't finished
    calibration this run AND has no large-transfer history yet); just a
    real source feeding it now instead of a permanent placeholder.

Explicit non-goal, restated from calibration.py: this section does not
wire BASELINE_MBPS_LARGE into LARGE_PAYLOAD_SEMAPHORE or any pool/lane
sizing. That consumption is 5C‑i, which runs after this ships.

── Section 5C‑i (v25.5C‑i) — Large-Payload Dedicated Pool & Proportional
   Capping ──────────────────────────────────────────────────────────────
Companion: MPSAS_Section5C_Split_Developer_Guide.docx, Section 5C‑i. Root
cause (5C‑i.1): small-file bursts and huge single-payload transfers share
ONE concurrency pool (TRANSFER_SEMAPHORE), sized from one Gate 4 number —
the design guide's own "weigh station treating trucks and motorcycles
under different sub-policies on the same road" analogy describes exactly
the split that never got built into code. This section builds it.

  - HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD and the classifier that compares
    against it (is_huge_payload()) moved DOWN to config.py (L0) this
    section — see that module's own 5C‑i block for why: sync_ops.py (L3)
    needs the identical classifier to route a transfer's pool acquisition,
    and an L3 module cannot import this L4 module. _select_active_
    baseline() below is updated to call config.is_huge_payload() instead
    of comparing against a module-local copy of the same threshold — same
    behavior, one fewer place the number could drift.

  - state.LARGE_PAYLOAD_SEMAPHORE (new, state.py) is the dedicated
    huge-payload pool sync_ops.py's router now acquires instead of
    TRANSFER_SEMAPHORE whenever config.is_huge_payload(total_chunks) is
    true for that file.

  - _run_tick() below sizes BOTH pools every tick:
      1. TRANSFER_SEMAPHORE's local_derived/gate4 computation (5B) is
         completely UNCHANGED — 5C‑i.2 bullet 2: "No change to how the
         small-file pool is derived." A proportional cap is applied to
         the RESULT afterward (next bullet), which is a clamp step, not a
         change to the derivation itself.
      2. Both pools' final numbers are proportionally capped against Gate
         0's admission ceiling (admission_gate.safety_ceiling — the
         physical limit from calibration, not its live AIMD-evaluated
         current_limit) so they can never together exceed it (5C‑i.2
         bullet 4). LARGE_PAYLOAD_POOL_RESERVE_PCT (config.py) sets the
         large pool's proportional share; the small pool's cap is
         whatever's left (admission_ceiling - large_share_ceiling). This
         is a hard structural guarantee — it holds regardless of what
         fleet leases or baselines do on any given tick, by construction
         (see _run_tick's own comments).
      3. LARGE_PAYLOAD_SEMAPHORE's own target is derived by
         _derive_large_payload_pool_target() — same gate-chain shape as
         TRANSFER_SEMAPHORE's, with the bandwidth signal replaced by
         BASELINE_MBPS_LARGE (5C‑ii's real, per-device number) and
         disk_io's lane count REUSED from the same tick's small-pool
         computation rather than recomputed (both pools' transfers hit
         the same physical disk).

This section does not touch calibration.py (5C‑ii, already shipped), does
not add requeue/enforcement (5D), and does not touch fleet_client.py (5E)
— it does not request a second, independent fleet lease for the
large-payload pool; see _derive_large_payload_pool_target()'s own
docstring for that judgment call.
"""
import collections
import threading
import time

import debug_logger as log
from .config import (
    DYNAMIC_MAX_LANES, CHUNK_SIZE,
    ROLLING_LARGE_BASELINE_WINDOW_SECONDS,
    HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD, is_huge_payload,
    LARGE_PAYLOAD_POOL_RESERVE_PCT,
    BANDWIDTH_PROBE_BLOB_KB, BANDWIDTH_PROBE_INTERVAL_SECONDS,
)
from .gate import bdp_lanes, rate_to_bytes_per_sec, RATE_UNIT_MBPS, RATE_UNIT_MB_PER_SEC
from .state import (
    LOCAL_GATES, initialize_local_gates, resize_transfer_semaphore,
    resize_large_payload_semaphore,
    report_chunk_result, record_file_completed, get_recent_completions,
    get_local_baseline_mbps_large,
)
from . import fleet_client

# report_chunk_result / record_file_completed are re-exported here
# (implemented in state.py, L1 — see that module for why) purely so this
# module's own docstring/API surface stays discoverable as "throttle_monitor
# owns per-tick gate evaluation AND the reporting contract that feeds it."
# The one and only implementation of both lives in state.py; these are
# just name aliases so `throttle_monitor.report_chunk_result(...)` still
# reads correctly to anyone following the guide's prose.
__all_extra__ = ["report_chunk_result", "record_file_completed"]

# ══════════════════════════════════════════════════════════════════════════
# Tick cadence
# ══════════════════════════════════════════════════════════════════════════
# The real value fleet_client.DEFAULT_TICK_INTERVAL_SECONDS was a stand-in
# for (see that module's TODO(Section 4)) — 5s matches the guide's own
# worked example in 4A.3 ("6 ticks * 5s = 30s rolling window").
MONITOR_TICK_INTERVAL = 5   # seconds

# How often (in ticks) to run the heavier fleet upkeep calls (heartbeat,
# stale-lease reclaim). Not guide-specified; running these every single
# tick would mean a Firebase round trip every 5s per device for upkeep
# that doesn't need sub-30s freshness — reclaim_stale_leases' own
# "stale after 2x tick interval" logic (fleet_client.py 3.6) already gives
# plenty of margin at this cadence.
FLEET_UPKEEP_EVERY_N_TICKS = 6   # ~30s at the default tick interval

# ══════════════════════════════════════════════════════════════════════════
# 4A.3 — Fleet-wide throughput floor (verbatim from the guide)
# ══════════════════════════════════════════════════════════════════════════
ROLLING_THROUGHPUT_WINDOW_TICKS = 6   # e.g. 6 ticks * 5s = 30s rolling window
BASELINE_FILES_PER_HOUR = 9000        # conservative edge of the known-good range
SUSTAINED_BREACH_TICKS = 3            # must breach 3 consecutive ticks, not 1

# CAUTION (guide 4A.3 box): the huge-payload workload needs its OWN MB/s
# baseline, never blended with BASELINE_FILES_PER_HOUR. Section 5C‑ii
# replaces what used to be a permanent `BASELINE_MBPS_LARGE = None`
# placeholder here with a live value computed every tick by
# _current_baseline_mbps_large() below (fresh per-device calibration +
# rolling learned baseline, whichever is more conservative) — see this
# module's own 5C‑ii docstring block for the full writeup.

# HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD (guide 4A.3: "pick which [baseline]
# applies from the current workload's average chunk-to-file ratio") now
# lives in config.py (Section 5C‑i) — imported above — so sync_ops.py's
# pool router can share the identical classifier instead of this module
# keeping a private copy. Still 4.0, unchanged; see config.py's 5C‑i block
# for the full reasoning.

# guide 4C.1 step 6: throughput-floor *enforcement* is the LAST rollout
# step, enabled only once tuned. This module builds the check (below) and
# feeds it real numbers every tick regardless, so the breach counter and
# logging are live from day one — but a breach found here does not itself
# take any throttling action while this flag is False. 4C flips it on.
ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT = False


def check_throughput_floor(rolling_fph, breach_counter):
    """guide 4A.3, verbatim. Returns (triggered, updated_breach_counter)."""
    breach_counter = breach_counter + 1 if rolling_fph < BASELINE_FILES_PER_HOUR else 0
    triggered = breach_counter >= SUSTAINED_BREACH_TICKS
    if triggered:
        log.warning(f'[FleetMonitor] sustained throughput breach: '
                    f'{rolling_fph:.0f} files/hr < {BASELINE_FILES_PER_HOUR} for {breach_counter} ticks')
    return triggered, breach_counter


def check_mbps_floor(rolling_mbps, breach_counter, baseline_mbps_large=None):
    """Same shape as check_throughput_floor, for the huge-payload workload's
    MB/s baseline (guide 4A.3 CAUTION box — the two baselines are checked
    separately, never blended).

    Section 5C‑ii: `baseline_mbps_large` is now supplied by the caller
    (_current_baseline_mbps_large() below — fresh calibration + rolling
    corroboration, whichever is more conservative) instead of this
    function reading a permanently-None module constant. Still no-ops
    (not-triggered, counter unchanged) whenever no baseline is available
    yet — same fail-quiet behavior as before 5C‑ii, just a real source
    feeding it now instead of a TODO.
    """
    if baseline_mbps_large is None:
        return False, breach_counter
    breach_counter = breach_counter + 1 if rolling_mbps < baseline_mbps_large else 0
    triggered = breach_counter >= SUSTAINED_BREACH_TICKS
    if triggered:
        log.warning(f'[FleetMonitor] sustained MB/s breach: '
                    f'{rolling_mbps:.1f} MB/s < {baseline_mbps_large:.1f} for {breach_counter} ticks')
    return triggered, breach_counter


# ══════════════════════════════════════════════════════════════════════════
# Gate 4 — derived limit, read by whoever sizes the real thread pool
# ══════════════════════════════════════════════════════════════════════════
_gate4_lock  = threading.Lock()
_gate4_limit = DYNAMIC_MAX_LANES   # inert startup value until the monitor's first tick


def get_gate4_limit() -> int:
    """Current derived concurrency limit (guide: min(gate0, gate1, gate2,
    gate3, fleet_lease)). Safe to call from any thread at any time —
    returns the config.DYNAMIC_MAX_LANES starting value until the monitor
    has run at least one tick, exactly the "zero behavior change by
    default" value the semaphore was already initialized with (state.py).
    """
    with _gate4_lock:
        return _gate4_limit


def _set_gate4_limit(value: int) -> None:
    global _gate4_limit
    with _gate4_lock:
        _gate4_limit = max(1, int(value))


# ══════════════════════════════════════════════════════════════════════════
# Rolling throughput tracking (feeds check_throughput_floor / check_mbps_floor)
# ══════════════════════════════════════════════════════════════════════════
# The raw recording (record_file_completed) and its backing deques live in
# state.py (L1), same layering reason as report_chunk_result above — L3
# callers (sync_ops.py) cannot import this L4 module. This module only
# reads the aggregated snapshot via state.get_recent_completions().
def _rolling_window_stats(window_seconds: float):
    """Returns (files_per_hour, avg_chunks_per_file, mbps) measured over
    the last `window_seconds` of state.record_file_completed() calls.
    """
    recent_files, recent_bytes = get_recent_completions(window_seconds)
    file_count = len(recent_files)
    if file_count == 0 or window_seconds <= 0:
        return 0.0, 0.0, 0.0
    files_per_hour = file_count * (3600.0 / window_seconds)
    avg_chunks     = sum(recent_files) / file_count
    mbps           = (sum(recent_bytes) / (1024.0 * 1024.0)) / window_seconds if recent_bytes else 0.0
    return files_per_hour, avg_chunks, mbps


def _current_baseline_mbps_large():
    """Section 5C‑ii.2 bullet 4 (verbatim): "At any point check_throughput_
    floor needs a comparison value, use whichever of the two — fresh
    calibration or rolling baseline — is more conservative at that
    moment."

    Combines:
      1. state.get_local_baseline_mbps_large() — this process's fresh
         per-device calibration reading (calibration.py, recomputed every
         calibration pass, never carried over from a previous boot).
      2. A rolling learned baseline over the trailing
         ROLLING_LARGE_BASELINE_WINDOW_SECONDS (30-60 min) of this
         device's own real large-transfer traffic — reusing
         _rolling_window_stats() with a longer window than the 30s
         tick-level call in _monitor_loop below, rather than a second
         rolling-average mechanism next to state.py's existing completion
         deques.

    "More conservative" = the LOWER of the two, matching this codebase's
    consistent use of "conservative" to mean "assume less, protect
    against overconfidence" throughout calibration.py.

    _rolling_window_stats() returns 0.0 (not None) for a window with zero
    completions — that's indistinguishable from a genuine 0 MB/s reading
    using its return value alone, so a zero rolling reading is treated
    here as "no rolling reading yet", not as a real sample that would
    instantly out-conservative a perfectly good fresh calibration value.

    Returns None if neither source has a reading yet — check_mbps_floor's
    existing None handling is unchanged: None means "not enough
    information", not "0 MB/s".
    """
    fresh = get_local_baseline_mbps_large()
    _, _, rolling_raw = _rolling_window_stats(ROLLING_LARGE_BASELINE_WINDOW_SECONDS)
    rolling = rolling_raw if rolling_raw > 0 else None
    candidates = [v for v in (fresh, rolling) if v is not None]
    return min(candidates) if candidates else None


def _select_active_baseline(avg_chunks_per_file: float) -> str:
    """guide 4A.3: "pick which [baseline] applies from the current
    workload's average chunk-to-file ratio". Returns "files" or "mbps".

    Section 5C‑i: now calls config.is_huge_payload() — the same
    classifier sync_ops.py's pool router uses — instead of comparing
    against a module-local copy of the threshold.
    """
    return "mbps" if is_huge_payload(avg_chunks_per_file) else "files"


def _derive_large_payload_pool_target(disk_io_lanes, granted: float,
                                       large_share_ceiling: int) -> int:
    """Section 5C‑i.2 bullet 3 — LARGE_PAYLOAD_SEMAPHORE's target lane
    count for this tick. Same gate-chain shape as TRANSFER_SEMAPHORE's
    local_derived (5B: convert every RATE to a lane COUNT, then min()),
    but:

      - bandwidth's signal is BASELINE_MBPS_LARGE (this pool's own, real,
        per-device large-transfer baseline — 5C‑ii's
        _current_baseline_mbps_large(), fresh calibration + rolling
        corroboration, whichever is more conservative) instead of the
        live bandwidth gate's small-chunk reading. Converted through the
        SAME gate.bdp_lanes() formula 5B‑ii introduced, using the
        bandwidth gate's own live rolling p95 latency (current_p95_
        latency_seconds()) for observed_completion_seconds — BASELINE_
        MBPS_LARGE describes network throughput, the same kind of
        resource the bandwidth gate measures, just sampled with a
        large-transfer probe instead of a single-chunk one (calibration.py
        5C‑ii).
      - disk_io's lane count is REUSED from the caller (this tick's
        small-pool computation), not recomputed — large transfers write
        to the same physical disk small-file transfers do, so a second,
        independently-computed disk_io reading for the same tick would
        just be a race against the first one for no benefit.
      - the fleet-lease slice is a proportional share of the SAME lease
        already granted this tick (`granted`), not a second try_lease()
        call. JUDGMENT CALL: the guide does not specify whether the
        large-payload pool should hold its own independent lease: it
        draws from the one shared fleet quota, it doesn't get a second
        one. A second per-tick Firebase round trip purely to re-derive a
        number that would just be a fixed proportion of one already in
        hand adds cost (and a second point where the tick could fail)
        without adding information.

    Falls back toward 1 lane whenever a required input isn't available
    yet (no baseline_mbps_large this run, or the fleet lease this tick is
    thin/zero) — "never start optimistic" on a pool with an incomplete
    picture, same philosophy as gate.Gate.current_limit starting at floor
    (guide 2.4). Always capped at large_share_ceiling regardless of what
    the gate-chain minimum comes out to (5C‑i.2 bullet 4) — this is the
    structural half of the proportional-cap guarantee; see _run_tick().
    """
    candidates = []

    baseline_mbps_large = _current_baseline_mbps_large()
    bandwidth_gate = LOCAL_GATES.get("bandwidth")
    if baseline_mbps_large is not None and bandwidth_gate is not None:
        # 5B‑ii: BASELINE_MBPS_LARGE converted to bytes/sec, paired with
        # the bandwidth gate's own LIVE rolling p95 (never a hand-picked
        # target_seconds) — see gate.bdp_lanes()/Gate.current_p95_latency_
        # seconds() for the full formula.
        throughput_bytes_per_sec = rate_to_bytes_per_sec(
            baseline_mbps_large, RATE_UNIT_MB_PER_SEC)
        p95_latency_seconds = bandwidth_gate.current_p95_latency_seconds()
        candidates.append(bdp_lanes(throughput_bytes_per_sec,
                                     p95_latency_seconds, CHUNK_SIZE))

    if disk_io_lanes is not None:
        candidates.append(disk_io_lanes)

    # Proportional slice of THIS tick's already-granted fleet lease
    # (never a second try_lease() call — see docstring above). A
    # zero/thin lease correctly drags this candidate toward 0, which the
    # final max(1, ...) below then floors at the "never fully starve"
    # minimum, same rule TRANSFER_SEMAPHORE's own gate4 follows.
    candidates.append(granted * LARGE_PAYLOAD_POOL_RESERVE_PCT)

    if not candidates:
        # Nothing to derive from at all (shouldn't normally happen — the
        # fleet-lease candidate above is always appended — kept as a
        # defensive floor in case that ever changes).
        return 1

    derived = min(candidates)
    return max(1, min(int(derived), large_share_ceiling))


# ══════════════════════════════════════════════════════════════════════════
# The monitor loop itself
# ══════════════════════════════════════════════════════════════════════════
_monitor_stop   = threading.Event()
_monitor_thread = None
_monitor_lock   = threading.Lock()


def start_monitor(project: str, tick_interval: float = MONITOR_TICK_INTERVAL):
    """Starts the periodic monitor thread for `project`. Idempotent — a
    second call while already running is a no-op (same convention as
    state.initialize_local_gates()).

    NOT called anywhere by default in this release (see module docstring's
    "inert by default" section) — this is 4B's / 4C's entry point.
    """
    global _monitor_thread
    with _monitor_lock:
        if _monitor_thread is not None and _monitor_thread.is_alive():
            log.debug(f"[ThrottleMonitor] start_monitor({project}): already running")
            return
        initialize_local_gates()
        try:
            fleet_client.init_fleet_quota(project)
        except Exception as e:
            log.warning(f"[ThrottleMonitor] start_monitor({project}): "
                        f"init_fleet_quota failed: {e}")
        _monitor_stop.clear()
        _monitor_thread = threading.Thread(
            target=_monitor_loop, args=(project, tick_interval),
            name="ThrottleMonitor", daemon=True,
        )
        _monitor_thread.start()
        log.info(f"[ThrottleMonitor] started for project={project!r} "
                 f"tick_interval={tick_interval}s")


def stop_monitor(timeout: float = 5.0):
    global _monitor_thread
    with _monitor_lock:
        if _monitor_thread is None:
            return
        _monitor_stop.set()
        _monitor_thread.join(timeout=timeout)
        if _monitor_thread.is_alive():
            log.warning("[ThrottleMonitor] stop_monitor: thread did not exit "
                        f"within {timeout}s")
        else:
            log.info("[ThrottleMonitor] stopped")
        _monitor_thread = None


def _monitor_loop(project: str, tick_interval: float):
    breach_counter_files = 0
    breach_counter_mbps  = 0
    was_cooldown_active  = False
    tick_num             = 0

    log.debug(f"[ThrottleMonitor] loop starting for project={project!r}")

    while not _monitor_stop.wait(tick_interval):
        tick_num += 1
        t_tick = time.monotonic()
        try:
            _run_tick(project, tick_num, tick_interval)
        except Exception as e:
            # A tick failing must never kill the loop — same defensive
            # posture as janitor.run_janitor's per-stage try/except.
            log.warning(f"[ThrottleMonitor] tick {tick_num} failed: {e}", exc_info=True)
            continue

        # Throughput floor check (guide 4A.3) — evaluated every tick
        # regardless of ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT, so the signal
        # and its history exist from day one (guide 4C.1 step 7: "never
        # add logging retroactively after an incident").
        fph, avg_chunks, mbps = _rolling_window_stats(
            ROLLING_THROUGHPUT_WINDOW_TICKS * tick_interval)
        baseline = _select_active_baseline(avg_chunks)
        if baseline == "files":
            triggered, breach_counter_files = check_throughput_floor(fph, breach_counter_files)
            breach_counter_mbps = 0
        else:
            # Section 5C‑ii: live value (fresh calibration + rolling
            # corroboration, whichever is more conservative) instead of
            # the old permanently-None module constant.
            current_baseline_mbps_large = _current_baseline_mbps_large()
            triggered, breach_counter_mbps = check_mbps_floor(
                mbps, breach_counter_mbps, current_baseline_mbps_large)
            breach_counter_files = 0

        if triggered and ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT:
            # 4C's job to decide the real enforcement action once enabled
            # (rollout step 6). Flagged here rather than implemented
            # silently — this module's job (4A) is to detect and log, not
            # to invent the corrective action.
            log.warning("[ThrottleMonitor] throughput floor enforcement is "
                        "enabled but no corrective action is wired yet "
                        "(4C's job) — breach logged only.")

        log.debug(f"[ThrottleMonitor] tick {tick_num} done in "
                  f"{time.monotonic() - t_tick:.3f}s "
                  f"(fph={fph:.0f} avg_chunks/file={avg_chunks:.2f} mbps={mbps:.2f} "
                  f"baseline={baseline})")


def _fire_bandwidth_probe():
    """6B.3 — scheduled keepalive probe, belt-and-suspenders.

    6B.2 alone fixes the reference-hardware failure (a device with real
    traffic in both directions now gets real samples in both gates). But
    a device that is genuinely idle in one direction for an extended
    stretch still deserves a bound on how stale that Gate's data can
    get. This fires a small (BANDWIDTH_PROBE_BLOB_KB) synthetic transfer,
    reusing calibration.py's own blob-transfer mechanism (guide 2.4) —
    no separate code path to drift out of sync with real traffic — and
    reports the result through the exact same report_chunk_result
    ("bandwidth", ...) path real chunk transfers use.

    CAUTION (6B.3): the caller in _run_tick() fires this OUTSIDE
    TRANSFER_SEMAPHORE/LARGE_PAYLOAD_SEMAPHORE acquisition — it must
    never consume a permit from either pool, or a starved bandwidth Gate
    would make its own remedy harder to schedule. Mirrors the existing
    rule that calibration itself must not run under fleet load (guide
    2.4's caution box).
    """
    from . import calibration
    ok, latency_ms = calibration.measure_bandwidth_probe(BANDWIDTH_PROBE_BLOB_KB)
    report_chunk_result("bandwidth", ok, latency_ms)


def _run_tick(project: str, tick_num: int, tick_interval: float):
    """One monitor tick (guide 4A.1's three responsibilities, plus 5C‑i's
    dedicated large-payload pool):
      1. evaluate() Gates 0-2, honoring any active fleet cooldown (3.4/3.5)
      2. fleet-lease check + Gate 4 derivation (3.3)
      2b. [5C‑i] proportional cap of both pools against Gate 0's ceiling
      3. resize the real thread pool from Gate 4's derived value (4A.2)
      3b. [5C‑i] resize LARGE_PAYLOAD_SEMAPHORE from its own derived value
    """
    # disk_io's lane count for this tick, captured below so 5C‑i's
    # large-payload pool sizing can reuse it instead of recomputing —
    # both pools' transfers hit the same physical disk. Stays None on a
    # cooldown tick (the loop below doesn't run), same "not available yet"
    # meaning _derive_large_payload_pool_target() already handles.
    disk_io_lanes = None

    # ── 1. Fleet cooldown gate (guide 3.4/3.5) ──────────────────────────
    cooldown_active = fleet_client.is_global_cooldown_active(project)
    if cooldown_active:
        # Per guide 1.2/4.7 asymmetry: honoring an active cooldown means
        # holding steady, not evaluating for an increase. Local gates still
        # record whatever samples came in (evaluate() itself handles its
        # own cooldown/window logic independently), but Gate 4 is clamped
        # to not exceed the last derived value while fleet-wide cooldown is
        # in effect.
        local_derived = get_gate4_limit()
        log.debug(f"[ThrottleMonitor] tick {tick_num}: fleet cooldown active "
                  f"for {project!r} — holding Gate 4 at {local_derived}")
    else:
        # ── 6B.3: scheduled keepalive probe, fired BEFORE the gate loop
        #      below and OUTSIDE either transfer semaphore. Bounds how
        #      stale the bandwidth Gate's live data can ever get for a
        #      device that's genuinely idle in the upload direction for
        #      an extended stretch — 6B.2 alone only helps once real
        #      traffic actually flows in both directions. ──────────────
        bandwidth_gate = LOCAL_GATES.get("bandwidth")
        if bandwidth_gate is not None:
            seconds_since_last_sample = (
                time.monotonic() - bandwidth_gate.last_sample_monotonic
                if bandwidth_gate.last_sample_monotonic else float("inf")
            )
            if seconds_since_last_sample >= BANDWIDTH_PROBE_INTERVAL_SECONDS:
                log.info(f"[ThrottleMonitor] bandwidth Gate stale for "
                         f"{seconds_since_last_sample:.0f}s — firing keepalive "
                         f"probe ({BANDWIDTH_PROBE_BLOB_KB}KB)")
                _fire_bandwidth_probe()

        # Section 5B fix: convert every RATE (bandwidth Mbps, disk_io MB/s)
        # to a lane COUNT before it ever sits in the same list as
        # admission's raw count. Naming this local_limits_as_lane_counts
        # (not local_limits) is deliberate — 5F caution #105: a future edit
        # that skips conversion should look wrong on sight.
        local_limits_as_lane_counts = []
        for name in ("admission", "bandwidth", "disk_io"):
            gate = LOCAL_GATES.get(name)
            if gate is None:
                continue
            raw_value = gate.evaluate()
            if name == "admission":
                # admission's raw value IS ALREADY a lane/worker count
                # (guide 5B.5, 5F caution #108: "do not fix this later") —
                # never route it through rate_to_lanes(), which would
                # silently reinterpret a count as a rate and reproduce the
                # exact bug this section closes.
                local_limits_as_lane_counts.append(raw_value)
                continue
            unit = RATE_UNIT_MBPS if name == "bandwidth" else RATE_UNIT_MB_PER_SEC
            # 5B‑ii: recomputed from THIS tick's gate reading and THIS
            # gate's own LIVE rolling p95 latency every time (5F cautions
            # #106/#107 — never cache a lane count from calibration time)
            # — never a hand-picked seconds value; current_p95_latency_
            # seconds() itself falls back to the calibration-seeded
            # bootstrap only until the rolling window has real samples.
            throughput_bytes_per_sec = rate_to_bytes_per_sec(raw_value, unit)
            p95_latency_seconds = gate.current_p95_latency_seconds()
            lanes = bdp_lanes(throughput_bytes_per_sec, p95_latency_seconds, CHUNK_SIZE)
            local_limits_as_lane_counts.append(lanes)
            if name == "disk_io":
                # [5C‑i] captured for reuse by the large-payload pool below
                # — see _derive_large_payload_pool_target()'s docstring.
                disk_io_lanes = lanes
        local_derived = (min(local_limits_as_lane_counts)
                          if local_limits_as_lane_counts else get_gate4_limit())

    # ── 2. Fleet lease (guide 3.3) — always request against the freshly
    #      re-evaluated local derived limit, never a stale cached one. ──
    requested = max(1, int(round(local_derived)))
    granted = fleet_client.try_lease(project, requested)
    gate4 = min(local_derived, granted) if granted else min(local_derived, 0)
    # try_lease's own fail-safe already grants 0 on a Firebase outage; a
    # granted=0 tick collapses Gate 4 to 0 rather than falling back to
    # local-only, matching guide 3.3's "Gate 4 always min(local, lease)" —
    # never bypassing the lease, even when it's empty because the pool is
    # legitimately exhausted right now.
    gate4 = max(0, gate4)

    # ── 2b. Section 5C‑i: proportional cap against Gate 0's admission
    #      ceiling. This is a clamp applied AFTER gate4's derivation above
    #      — 5C‑i.2 bullet 2's "no change to how the small-file pool is
    #      derived" refers to that derivation (5B's min() chain, untouched
    #      above); this is the separate structural cap 5C‑i.2 bullet 4
    #      requires so TRANSFER_SEMAPHORE and LARGE_PAYLOAD_SEMAPHORE can
    #      never together exceed the ceiling. admission_gate.safety_
    #      ceiling (the physical, calibrated limit — guide 2.3) is used
    #      here, not admission.evaluate()'s live AIMD value, because the
    #      reservation is meant to be a stable structural split, not one
    #      that shifts every time the admission gate's own AIMD state
    #      moves. ────────────────────────────────────────────────────────
    admission_gate = LOCAL_GATES.get("admission")
    admission_ceiling = (admission_gate.safety_ceiling if admission_gate is not None
                          else DYNAMIC_MAX_LANES)
    large_share_ceiling = max(1, int(admission_ceiling * LARGE_PAYLOAD_POOL_RESERVE_PCT))
    small_share_ceiling = max(1, int(admission_ceiling) - large_share_ceiling)
    # By construction, small_share_ceiling + large_share_ceiling never
    # exceeds admission_ceiling — the non-negotiable half of 5C‑i.2 bullet
    # 4 — regardless of what gate4/large_target independently derive to
    # below.
    if gate4 > 0:
        gate4 = min(gate4, small_share_ceiling)
    _set_gate4_limit(gate4 if gate4 > 0 else 1)   # never resize the pool to 0 permits

    # ── 3. Resize the real thread pool from Gate 4's derived value ─────
    resize_transfer_semaphore(get_gate4_limit())

    # ── 3b. Section 5C‑i: size LARGE_PAYLOAD_SEMAPHORE. Same gate-chain
    #      shape as TRANSFER_SEMAPHORE's local_derived, with the bandwidth
    #      signal replaced by BASELINE_MBPS_LARGE and disk_io's lane count
    #      reused from step 1 above — see _derive_large_payload_pool_
    #      target()'s own docstring for the full reasoning. ─────────────
    large_target = _derive_large_payload_pool_target(
        disk_io_lanes=disk_io_lanes, granted=granted,
        large_share_ceiling=large_share_ceiling)
    resize_large_payload_semaphore(large_target)

    # ── Periodic fleet upkeep (heartbeat, refill, stale-lease reclaim) ──
    if tick_num % FLEET_UPKEEP_EVERY_N_TICKS == 0:
        try:
            fleet_client.apply_token_refill(project, tick_interval * FLEET_UPKEEP_EVERY_N_TICKS)
        except Exception as e:
            log.warning(f"[ThrottleMonitor] apply_token_refill failed: {e}")
        try:
            fph, _, _ = _rolling_window_stats(ROLLING_THROUGHPUT_WINDOW_TICKS * tick_interval)
            fleet_client.write_heartbeat(project, files_per_hour=fph)
        except Exception as e:
            log.warning(f"[ThrottleMonitor] write_heartbeat failed: {e}")
        try:
            fleet_client.reclaim_stale_leases(project, tick_interval=tick_interval)
        except Exception as e:
            log.warning(f"[ThrottleMonitor] reclaim_stale_leases failed: {e}")

    log.debug(f"[ThrottleMonitor] tick {tick_num}: local_derived={local_derived:.3f} "
              f"requested={requested} granted={granted} -> gate4={get_gate4_limit()} "
              f"cooldown_active={cooldown_active} | "
              f"[5C‑i] admission_ceiling={admission_ceiling:.2f} "
              f"small_share_ceiling={small_share_ceiling} "
              f"large_share_ceiling={large_share_ceiling} "
              f"large_target={large_target}")
