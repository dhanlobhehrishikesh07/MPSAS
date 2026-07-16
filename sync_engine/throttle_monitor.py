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
   baselines") has no guide-specified number, same situation as
   fleet_client.DEFAULT_QUOTA_TOKENS_MAX / calibration's
   AVG_WORKER_MB_FOOTPRINT_ESTIMATE. Left as an explicit TODO(4B) constant
   below rather than a silently-guessed number — 4B's huge-payload test
   (guide 4.4 test #2) is what should produce the real measurement.

CAUTION (guide 4A.3 box, verbatim intent) — do not blend the small-file
baseline and the huge-payload baseline into one number. This module keeps
BASELINE_FILES_PER_HOUR and BASELINE_MBPS_LARGE as two separate constants
and picks between them per _select_active_baseline() below; never averages
or otherwise combines them.

── Section 5B (v25.5B) — Units Correctness & Lane Derivation ──────────────
Companion: MPSAS_Section5_RootCause_Developer_Guide.docx, Section 5B. Root
cause: _run_tick() collected admission.evaluate() (a COUNT), bandwidth.
evaluate() (Mbps — a RATE), and disk_io.evaluate() (MB/s — a different
RATE) into one list and took min(local_limits) as if all three were the
same kind of number. The resulting "6" looked plausible purely by
coincidence — a real link at 0.8 MB/s and a units error produced a number
in the same rough range a sane lane count would be. Change the link speed
and the coincidence stops holding.

Root-cause fix: every RATE is converted to a lane COUNT at the source via
gate.rate_to_lanes() before it goes anywhere near a min(). admission is
explicitly excluded from conversion — its raw value is already a count
(5B.5/5F caution #108: "do not fix this later" by routing it through
rate_to_lanes() too). The receiving variable is named
local_limits_as_lane_counts, not local_limits, deliberately — 5F
consolidated caution #105 asks that the name make a future edit that
skips conversion "look wrong on sight."

Lanes are recomputed from the CURRENT gate reading every tick (5F caution
#106: never cache a lane count from calibration time) using
config.target_seconds_per_chunk(gate.latency_threshold_ms) — derived from
that same gate's own AIMD trip point, never a hand-picked seconds value
(5F caution #107), so the lane formula and the AIMD DECREASE check can't
drift apart and start oscillating against each other.

This section changes ONLY how the three local gate readings are combined
into local_derived. It does not touch calibration.py (5A, already shipped),
does not add the large-payload pool or BASELINE_MBPS_LARGE (5C), does not
add requeue or enforcement (5D), and does not touch fleet_client.py (5E).
"""
import collections
import threading
import time

import debug_logger as log
from .config import DYNAMIC_MAX_LANES, CHUNK_SIZE, target_seconds_per_chunk
from .gate import rate_to_lanes, RATE_UNIT_MBPS, RATE_UNIT_MB_PER_SEC
from .state import (
    LOCAL_GATES, initialize_local_gates, resize_transfer_semaphore,
    report_chunk_result, record_file_completed, get_recent_completions,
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
# baseline, never blended with BASELINE_FILES_PER_HOUR. No guide-specified
# number exists yet — TODO(4B): replace with the real measured sustained
# MB/s from test #2 (guide 4.4) on reference hardware. Left unset (None)
# rather than a guessed number so a large-payload run can't silently trip
# (or silently fail to trip) the floor against a placeholder.
BASELINE_MBPS_LARGE = None            # TODO(4B): set from test #2's measurement

# Chunk-to-file-count ratio above which a tick's workload is treated as
# "huge-payload" rather than "small-file burst" for baseline selection
# (guide 4A.3: "pick which one applies from the current workload's average
# chunk-to-file ratio"). Not guide-specified numerically; one chunk per
# file is the small-burst norm (CHUNK_SIZE=10MB comfortably covers most
# small files), so anything averaging noticeably more chunks/file across
# the window is workload-shaped like the huge-single-payload test case.
HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD = 4.0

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


def check_mbps_floor(rolling_mbps, breach_counter):
    """Same shape as check_throughput_floor, for the huge-payload workload's
    MB/s baseline (guide 4A.3 CAUTION box — the two baselines are checked
    separately, never blended). No-ops (returns not-triggered, unchanged
    counter) while BASELINE_MBPS_LARGE is unset — see TODO above.
    """
    if BASELINE_MBPS_LARGE is None:
        return False, breach_counter
    breach_counter = breach_counter + 1 if rolling_mbps < BASELINE_MBPS_LARGE else 0
    triggered = breach_counter >= SUSTAINED_BREACH_TICKS
    if triggered:
        log.warning(f'[FleetMonitor] sustained MB/s breach: '
                    f'{rolling_mbps:.1f} MB/s < {BASELINE_MBPS_LARGE} for {breach_counter} ticks')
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


def _select_active_baseline(avg_chunks_per_file: float) -> str:
    """guide 4A.3: "pick which [baseline] applies from the current
    workload's average chunk-to-file ratio". Returns "files" or "mbps".
    """
    return "mbps" if avg_chunks_per_file >= HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD else "files"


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
            triggered, breach_counter_mbps = check_mbps_floor(mbps, breach_counter_mbps)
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


def _run_tick(project: str, tick_num: int, tick_interval: float):
    """One monitor tick (guide 4A.1's three responsibilities):
      1. evaluate() Gates 0-2, honoring any active fleet cooldown (3.4/3.5)
      2. fleet-lease check + Gate 4 derivation (3.3)
      3. resize the real thread pool from Gate 4's derived value (4A.2)
    """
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
            # Recomputed from THIS tick's gate reading and THIS gate's own
            # latency_threshold_ms every time (5F cautions #106/#107) —
            # never cached from calibration time, never a hand-picked
            # seconds value independent of the gate's own AIMD threshold.
            target_seconds = target_seconds_per_chunk(gate.latency_threshold_ms)
            lanes = rate_to_lanes(raw_value, unit, target_seconds, CHUNK_SIZE)
            local_limits_as_lane_counts.append(lanes)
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
    _set_gate4_limit(gate4 if gate4 > 0 else 1)   # never resize the pool to 0 permits

    # ── 3. Resize the real thread pool from Gate 4's derived value ─────
    resize_transfer_semaphore(get_gate4_limit())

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
              f"cooldown_active={cooldown_active}")
