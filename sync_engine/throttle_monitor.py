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

── Live as of this release ──────────────────────────────────────────────────
The 4C rollout step this module's docstring used to describe as future work
has happened: threads.py:81 calls core.start_monitor(core.FLEET_POOL_KEY)
unconditionally on every server start, so this monitor thread, calibration,
the three local AIMD gates, and the Section 3 fleet-lease/heartbeat calls
are all live in this release, not opt-in test-harness-only.

report_chunk_result() and record_file_completed() are correspondingly live
too: sync_ops.py and apply_ops.py call them on the outbound/inbound chunk
paths, and since start_monitor() now runs by default, their target gates/
counters are populated from process start — they are not no-ops in
practice, only in the hypothetical case where start_monitor() was never
called.

── Section 1G (this release) ────────────────────────────────────────────────
_run_tick() now resizes THREE pools every tick, not two: the existing
resize_transfer_semaphore(get_gate4_limit()) and
resize_large_payload_semaphore(large_target) calls (state.py) are joined
by a third, apply_ops.resize_download_pool(get_gate4_limit()) — turning
Section 1F's one-time, server-start-only get_gate4_limit() proxy into an
ongoing, live resize. The import is deliberately LAZY (inside _run_tick(),
not this module's top-level import block) rather than added alongside the
state.py imports above — apply_ops.py already does
`from .throttle_monitor import get_gate4_limit` (lazily, inside its own
_initial_download_pool_limit(), for the same reason) to size DOWNLOAD_POOL
at construction time; a top-level `from .apply_ops import
resize_download_pool` here would make that a genuine load-time cycle
(throttle_monitor -> apply_ops -> throttle_monitor) the moment
sync_engine/__init__.py's import order changed, not just an awkward one.
Deferring the import to call time (well after both modules have finished
loading, since a tick only ever fires once start_monitor()'s background
thread is running) keeps the one-way edge apply_ops -> throttle_monitor
that Section 1F's own design-decision note (CHANGES_v25.8C.md) called
for, without relying on import order alone to make it safe.

── Section 1I (post-1F correction) ──────────────────────────────────────────
_run_tick() now resizes FOUR pools every tick, not three: Section 1G's
apply_ops.resize_download_pool(get_gate4_limit()) call is joined by a
fourth, apply_ops.resize_download_chunk_pool(get_gate4_limit()) — same
lazy-import shape, same reasoning, immediately below it in the tick.
This closes a gap Section 1F left open: DOWNLOAD_POOL only ever bounded
how many FILES download at once, never how many CHUNKS download at
once — each DOWNLOAD_POOL worker's own per-batch chunk fan-out was still
a hardcoded ThreadPoolExecutor(max_workers=5) inside apply_ops.py's
_download_file_chunks(), untouched by any gate through v25.8E. See
apply_ops.py's own Section 1I block comment for the full account of
what was wrong and why a second, independent pool (not a shared one
with DOWNLOAD_POOL) is the fix.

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
    SMALL_POOL_PROBE_MULTIPLIER, SMALL_POOL_PROBE_INTERVAL_TICKS,
    SMALL_POOL_PROBE_MAX_ABS,
)
from .gate import bdp_lanes, rate_to_bytes_per_sec, RATE_UNIT_MB_PER_SEC
from .state import (
    LOCAL_GATES, initialize_local_gates, resize_transfer_semaphore,
    resize_large_payload_semaphore, resize_sync_dispatch_pool,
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

    Called by default in this release: threads.py:81 calls
    core.start_monitor(core.FLEET_POOL_KEY) unconditionally on every
    server start (see module docstring's "Live as of this release"
    section).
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


# ══════════════════════════════════════════════════════════════════════════
# Section 7A (v25.7A) — AIMD-Driven Small-Pool Sizing
# ══════════════════════════════════════════════════════════════════════════
# Companion: MPSAS_Section7_Split_Developer_Guide.docx, 7A. Root cause: the
# real-hardware run 6A/6B/6C's own Section 3 mandated (§3 of that guide)
# failed its own re-verification bar — gate4 stayed pinned at exactly 1
# permit for all 61/61 ticks of a ~7-minute small-file-burst run, ~1,455
# files/hour against the 9,000-11,000 non-negotiable baseline. admission/
# bandwidth/disk_io (guide 2.5) already run a full AIMD loop internally —
# evaluate() updates each gate's own current_limit every tick, additive-
# increase on clean windows, multiplicative-decrease on trouble — but the
# small-pool derivation above (5B/5B-ii) never read that number. Instead it
# computed a second, passive one via gate.bdp_lanes() (bytes-in-flight /
# Little's Law for ONE continuous pipe) — the right formula for
# LARGE_PAYLOAD_SEMAPHORE, the wrong one for TRANSFER_SEMAPHORE, whose job
# is parallelizing many independent small files dominated by fixed
# per-file overhead, not bytes-in-flight. On real reference hardware
# (~6-17 Mbps upload, ~2-6.6s p95 — both gates measuring correctly)
# bdp_lanes() legitimately floors under 1.0 lane for a 10MB CHUNK_SIZE on
# every tick: not a bug in the formula's arithmetic, a bug in applying that
# formula to this pool at all. A pool capped at 1 permit never queues, so
# the measured latency looks clean, which keeps confirming "you don't need
# more than 1" — a biased feedback loop that cannot discover capacity it is
# never permitted to try.
#
# Root-cause fix: TRANSFER_SEMAPHORE's target is now a direct read of each
# contributing gate's own current_limit — the exact number each gate's
# AIMD evaluate() loop already converged on — instead of a second,
# independently-computed bytes-based number. This adds zero new state to
# gate.py: current_limit already exists on every gate, is already updated
# on every evaluate() call, and is already covered by
# test_gate_section2.py's 9/9 passing suite. LARGE_PAYLOAD_SEMAPHORE's own
# derivation (_derive_large_payload_pool_target() below) is completely
# UNCHANGED — bdp_lanes() remains exactly right there, because a huge
# single payload genuinely is one continuous pipe to keep saturated. disk_
# io's bdp_lanes() reading is therefore still computed every tick in
# _run_tick() below, purely so the large pool can keep reusing it (5C-i) —
# 7A does not remove that computation, only stops the SMALL pool from
# consuming it.
#
# JUDGMENT CALL: the guide's own worked example calls this with
# LOCAL_GATES["admission"] etc. (bracket access, assumes all three gates
# are always populated). This implementation keeps the defensive None-
# handling the pre-7A loop already had (a gate can be absent before
# initialize_local_gates() has run, or in a unit test that only installs
# a subset) — current_limit is read only from whichever of the three
# gates are actually present, and the function falls back to the last
# derived Gate 4 value if none are, mirroring the exact fallback the
# pre-7A `local_limits_as_lane_counts` empty-list case already used. This
# changes no behavior on the real, fully-initialized path (guide 7A.5:
# "does not modify gate.py, bdp_lanes(), or any Section 6 file" — this
# fallback touches neither).
# ══════════════════════════════════════════════════════════════════════════
# Section 7B (v25.7B) — Bandwidth/Disk_io as Brakes, Not Meters
# ══════════════════════════════════════════════════════════════════════════
# Companion: MPSAS_Section7_Split_Developer_Guide.docx, 7B. Root cause (one
# layer beneath 7A's own fix): after 7A, admission/bandwidth/disk_io's
# current_limit values jointly drive gate4 via min() — correct, but it
# re-introduces a subtler unit mismatch one level down. bandwidth/disk_io's
# AIMD windows still evaluate "clean"/"trouble" using guide 2.5's byte-
# oriented signals (failures, p95 vs latency_threshold_ms), tuned around
# large-payload-style traffic. Left unexamined, an overly-conservative
# bandwidth/disk_io gate could still silently cap gate4 below what admission
# — the only gate actually calibrated against the files/hour baseline
# (guide 2.3) — has itself earned through clean AIMD windows, just less
# catastrophically than 7A's pre-fix bdp_lanes() floor.
#
# Root-cause fix: split the ROLE, not just the number. admission.
# current_limit becomes the small pool's sole positive source. bandwidth
# and disk_io are demoted to veto-only inputs — they can still pull gate4
# DOWN (their existing multiplicative-decrease behavior, guide 2.5,
# unchanged) via in_decrease_state(), but a quiet/healthy bandwidth or
# disk_io gate no longer independently caps gate4 upward past what
# admission has already converged on. in_decrease_state() (gate.py) is not
# new logic — it is a one-line accessor exposing the same failures>=2 /
# p95>threshold condition evaluate() already computes internally on every
# tick; this sub-section adds the accessor, not the condition.
def _derive_small_pool_target(admission_gate, bandwidth_gate, disk_io_gate) -> int:
    """AIMD-driven small-pool sizing (7A), with bandwidth/disk_io demoted
    to veto-only inputs (7B). LARGE_PAYLOAD_SEMAPHORE is UNCHANGED and
    still calls bdp_lanes() per 5B-ii/5C-i.

    admission_gate.current_limit is the sole positive source — admission
    is the only one of the three gates actually calibrated against the
    files/hour baseline (guide 2.3). bandwidth_gate/disk_io_gate can only
    pull the target DOWN, and only while each is itself in a decrease
    state (guide 2.5's existing failures>=2 / p95>threshold condition,
    exposed via Gate.in_decrease_state() — not a new condition, just a
    read of the one evaluate() already computed this tick). A gate that
    is NOT currently vetoing contributes nothing here: its own current_
    limit is not consulted at all on a clean run, so it can no longer
    silently substitute its byte-oriented ceiling for admission's files-
    oriented one the way 7A's plain min() still allowed.

    JUDGMENT CALL (same defensive-None-handling precedent as 7A): the
    guide's own 7B.2 worked example assumes all three gates are always
    populated. This implementation keeps handling a missing gate rather
    than raising — admission_gate=None falls back to the last derived
    Gate 4 value (mirrors 7A's and the pre-7A empty-list fallback exactly,
    since without admission there is no positive source left to read);
    bandwidth_gate=None or disk_io_gate=None simply means that veto input
    is absent this tick and is skipped, not treated as a hard failure —
    identical in spirit to 7A's "a missing gate is skipped" rule.
    """
    if admission_gate is None:
        # No positive source available at all — hold at the last derived
        # value instead of guessing, same fallback 7A used for the
        # all-gates-missing case.
        return get_gate4_limit()

    target = admission_gate.current_limit
    for veto_gate in (bandwidth_gate, disk_io_gate):
        if veto_gate is not None and veto_gate.in_decrease_state():
            target = min(target, veto_gate.current_limit)
    return int(target)


def _run_tick(project: str, tick_num: int, tick_interval: float):
    """One monitor tick (guide 4A.1's three responsibilities, plus 5C‑i's
    dedicated large-payload pool):
      1. evaluate() Gates 0-2, honoring any active fleet cooldown (3.4/3.5)
      2. fleet-lease check + Gate 4 derivation (3.3)
      2b. [5C‑i] proportional cap of both pools against Gate 0's ceiling
      3. resize the real thread pool from Gate 4's derived value (4A.2)
      3b. [5C‑i] resize LARGE_PAYLOAD_SEMAPHORE from its own derived value
      3c. [Section 1G] resize DOWNLOAD_POOL (apply_ops.py) from the same
          get_gate4_limit() proxy Section 1F used for its one-time
          initial size — now an ongoing, per-tick resize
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

        # Section 7A: evaluate() every local gate every tick regardless —
        # this is what updates each gate's own AIMD current_limit (guide
        # 2.5's evaluate() loop, unchanged) and is required whether or not
        # that gate's number ends up feeding the small pool below.
        #
        # bandwidth/disk_io's raw evaluate() return (a RATE — Mbps / MB/s)
        # is no longer converted to a bdp_lanes() lane count for the SMALL
        # pool (7A root-cause fix — see this module's Section 7A docstring
        # block above _derive_small_pool_target()). disk_io's bdp_lanes()
        # conversion is still computed here and captured into disk_io_lanes
        # purely because LARGE_PAYLOAD_SEMAPHORE's derivation (5C‑i,
        # completely UNCHANGED by 7A) reuses it below — both pools' transfers
        # hit the same physical disk, so it's still the right unit there.
        admission_gate = LOCAL_GATES.get("admission")
        disk_io_gate = LOCAL_GATES.get("disk_io")

        if admission_gate is not None:
            admission_gate.evaluate()
        if bandwidth_gate is not None:
            bandwidth_gate.evaluate()
        if disk_io_gate is not None:
            raw_value = disk_io_gate.evaluate()
            # 5B‑ii: recomputed from THIS tick's gate reading and THIS
            # gate's own LIVE rolling p95 latency every time (never a
            # hand-picked seconds value) — unchanged, kept solely for the
            # large-payload pool's reuse below.
            throughput_bytes_per_sec = rate_to_bytes_per_sec(
                raw_value, RATE_UNIT_MB_PER_SEC)
            p95_latency_seconds = disk_io_gate.current_p95_latency_seconds()
            disk_io_lanes = bdp_lanes(throughput_bytes_per_sec,
                                       p95_latency_seconds, CHUNK_SIZE)

        # 7A.2/7B.2 — read the AIMD result that already exists on each
        # gate instead of computing a second, passive one; as of 7B,
        # admission.current_limit is the sole positive source and
        # bandwidth/disk_io only veto (pull down) while each is in its
        # own decrease state. Replaces the old local_limits_as_lane_counts
        # / min() chain for the SMALL pool only; LARGE_PAYLOAD_SEMAPHORE's
        # own chain (below, via _derive_large_payload_pool_target()) is
        # untouched. Call-site signature is unchanged from 7A — the role
        # split happens entirely inside _derive_small_pool_target().
        local_derived = _derive_small_pool_target(
            admission_gate, bandwidth_gate, disk_io_gate)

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

    # ── 2c. Section 7C: bounded, scheduled headroom probe (anti-
    #      endogeneity). Fires on a fixed tick interval, never while
    #      fleet cooldown is active (guide 7C.2's pseudocode uses the
    #      same `cooldown_active` this tick already computed in step 1 —
    #      no new signal). Tries double the ceiling gate4 has already
    #      earned, hard-capped by SMALL_POOL_PROBE_MAX_ABS and 5C‑i's own
    #      small_share_ceiling (never bypassed — the proportional cap is
    #      still the hard wall). This is a SINGLE-TICK trial only: it
    #      changes what gets requested from resize_transfer_semaphore()
    #      below for this tick, not any gate's current_limit — the next
    #      tick's local_derived is re-derived fresh from
    #      _derive_small_pool_target() (7A/7B, untouched by this probe),
    #      and admission's own next evaluate() call is what decides
    #      whether the extra concurrency was clean enough to earn a real,
    #      persisted increase. If the probed concurrency causes real
    #      trouble, the existing multiplicative-decrease (guide 2.5)
    #      fires on the very next evaluate() exactly as it would for
    #      organically-arrived traffic — the probe has no special
    #      protection. ──────────────────────────────────────────────────
    if (gate4 > 0 and not cooldown_active
            and tick_num % SMALL_POOL_PROBE_INTERVAL_TICKS == 0):
        probe_target = min(
            gate4 * SMALL_POOL_PROBE_MULTIPLIER,
            SMALL_POOL_PROBE_MAX_ABS,
            small_share_ceiling,   # 5C‑i's proportional cap is still the hard wall
        )
        # JUDGMENT CALL: the guide's own 7C.2 pseudocode applies
        # probe_target unconditionally on a scheduled tick. This
        # implementation only applies it when it's actually an increase
        # (probe_target > gate4) — on a tick where small_share_ceiling
        # already equals or is below the current gate4 (pool already at
        # its structural ceiling), min(...) would silently return
        # gate4 itself or lower; applying that "probe" would be a no-op
        # at best or a same-tick DECREASE at worst, neither of which
        # matches 7C.2's own stated intent ("try more, observe") or
        # 7C.3's "bounded blast radius" framing. Skipping a no-op/
        # decreasing probe changes no behavior on the real path this
        # guide's worked examples describe (gate4 below its ceiling).
        if probe_target > gate4:
            log.info(f"[ThrottleMonitor] small-pool headroom probe: "
                     f"{gate4} -> {probe_target} for this tick only")
            gate4 = probe_target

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

    # ── 3c. Section 1G: resize DOWNLOAD_POOL (apply_ops.py) every tick,
    #      using the SAME get_gate4_limit() proxy Section 1F already used
    #      for the pool's one-time initial size — this call is what turns
    #      that one-time proxy into an ongoing, live resize, per the
    #      roadmap's Phase 1 Step 3 note ("size initial value off
    #      get_gate4_limit() as a rough proxy") now paired with Step 4's
    #      tick-driven upkeep. Deliberately NOT a dedicated inbound gate
    #      (calibration, its own AIMD instance) — that decision is Phase
    #      2, Step 5, once real download-side baseline data exists from
    #      running with this proxy in place.
    #
    #      Import is LAZY (function-local, not this module's top-level
    #      import block) — see this module's own docstring, "Section 1G
    #      (this release)", for why: apply_ops.py -> throttle_monitor.py
    #      must stay the only load-time edge between these two modules,
    #      and a top-level import here in the reverse direction would
    #      reintroduce the exact import-cycle risk Section 1F's
    #      apply_ops.py-not-state.py placement was chosen to avoid. This
    #      import resolves cheaply (module already fully loaded, pulled
    #      from sys.modules) — it is not a per-tick disk/network cost. ──
    from .apply_ops import resize_download_pool
    resize_download_pool(get_gate4_limit())

    # ── 3d. Section 1I: resize DOWNLOAD_CHUNK_POOL (apply_ops.py) every
    #      tick, same get_gate4_limit() proxy and same lazy-import
    #      reasoning as 3c immediately above — see apply_ops.py's own
    #      Section 1I block comment for why this is a SECOND, independent
    #      pool rather than reusing DOWNLOAD_POOL for chunk work too
    #      (short version: a DOWNLOAD_POOL worker is itself the caller
    #      waiting on this pool's chunk work to finish — sharing one pool
    #      for both risks a self-deadlock at DOWNLOAD_POOL's own limit).
    #      This closes the gap left open through v25.8E: DOWNLOAD_POOL
    #      alone bounded how many FILES download at once, but each file's
    #      own chunk batch still fanned out through a hardcoded
    #      ThreadPoolExecutor(max_workers=5), untouched by any gate. ──
    from .apply_ops import resize_download_chunk_pool
    resize_download_chunk_pool(get_gate4_limit())

    # ── 3e. Subsection 1J‑3: resize SYNC_DISPATCH_POOL (state.py) every
    #      tick — the fifth resize call, same get_gate4_limit() proxy as
    #      the four above ("reuse as-is ... do not design a dedicated
    #      outbound-file-level target in this subsection," per
    #      MPSAS_Phase1_DevGuide_Section1J_Subsections.docx, Subsection
    #      1J‑3; that decision is Phase 2, Step 5, out of scope for 1J
    #      entirely — see MPSAS_Phase1_DevGuide_Section1J_Addendum.docx's
    #      closing "Next Action").
    #
    #      Depends on 1J‑1 (resize_sync_dispatch_pool() existing) and
    #      1J‑2 (SYNC_DISPATCH_POOL actually being in sync_create_file()'s
    #      dispatch path) both having already landed — before this tick,
    #      the pool existed but nothing resized it past its
    #      get_gate4_limit()-proxied startup value; this call is what
    #      turns that one-time proxy into an ongoing, live resize, the
    #      same shape 3c/3d already did for DOWNLOAD_POOL/DOWNLOAD_CHUNK_
    #      POOL in Sections 1G/1I.
    #
    #      Import is a TOP-LEVEL import (this module's own import block
    #      above), not a lazy function-local one like 3c/3d's apply_ops
    #      imports — no cycle risk here: state.py does not import FROM
    #      throttle_monitor.py at its own top level (it only reaches
    #      get_gate4_limit() via a lazy, function-scoped import inside
    #      state._initial_sync_dispatch_pool_limit(), purely for
    #      SYNC_DISPATCH_POOL's one-time startup size — see that
    #      function's own docstring), so throttle_monitor.py importing
    #      resize_sync_dispatch_pool FROM state.py at its top level is
    #      the same safe, already-established direction
    #      resize_transfer_semaphore / resize_large_payload_semaphore
    #      already use above, not a new edge.
    #
    #      Same non-blocking-tick contract as the other four: a shrink
    #      absorbs on SYNC_DISPATCH_POOL's own short-lived daemon thread
    #      (worker_pool.py, Section 1B) — this call itself never blocks
    #      waiting on an in-flight file upload to finish, so it cannot
    #      stall this tick's own 5-second cadence or the fleet lease/
    #      cooldown checks below it. ──────────────────────────────────
    resize_sync_dispatch_pool(get_gate4_limit())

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
              f"large_target={large_target} | "
              f"[Section 1G] download_pool_target={get_gate4_limit()} | "
              f"[Section 1I] download_chunk_pool_target={get_gate4_limit()} | "
              f"[Subsection 1J‑3] sync_dispatch_pool_target={get_gate4_limit()}")
