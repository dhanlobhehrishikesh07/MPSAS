"""
sync_engine.state
───────────────────
Layer L1 — Shared state & synchronization primitives.

This is the ONLY module that may define locks/sets/dicts that more than one
other module needs to read or write. Centralizing them here is what stops
the "two different files each define their own lock guarding the same data"
race condition described in the modularization plan. Every other module
imports the objects it needs from here instead of creating its own copy.

Owns:
  • LIVE_STATE / PROJECT_SYNC_STATE — the two in-memory mirrors of Firebase,
    shared across infra_stream, stream_bridge, watcher, janitor, reconciliation.
  • Receiver-written / sender-uploading path trackers — shared between the
    watcher (L4) and sync_ops/apply_ops (L3) to prevent upload/apply loops.
  • The GUI bridge — called from almost every layer above L1.
  • Adaptive velocity throttling.
  • TRANSFER_SEMAPHORE — shared between sync_ops (upload) and, indirectly,
    the overall transfer concurrency budget.
  • LARGE_PAYLOAD_SEMAPHORE — [Section 5C‑i] the dedicated huge-payload
    pool, independent of TRANSFER_SEMAPHORE. sync_ops.py acquires whichever
    of the two pools config.is_huge_payload() routes a transfer to;
    throttle_monitor.py resizes both every tick, proportionally capped
    against Gate 0's admission ceiling so neither can starve the other.
  • SYNC_DISPATCH_POOL — [Section 1J‑1] a third, independent
    ElasticWorkerPool that will gate sync_create_file()'s per-file
    (not per-chunk) dispatch — the outbound gap the Section 1J Addendum
    describes. As of this subsection it is purely additive: constructed
    here, resizable via resize_sync_dispatch_pool() below, but nothing
    submits to it yet (sync_ops.py's raw threading.Thread(...) call is
    untouched until Subsection 1J‑2) and nothing resizes it on a tick yet
    (throttle_monitor.py's fifth resize call is Subsection 1J‑3).
  • _active_listeners — the list of live Firebase stream handles. Shared
    between infra_stream.py (infrastructure streams) and stream_bridge.py
    (per-project streams) because both append to the same list and
    stop_all_streams() needs to close everything in one place.
  • _transfer_ready_events — [ISSUE 1 FIX] per-file_uuid threading.Event
    registry. Shared between stream_bridge.py (sets the event once a
    Transfer entry merge lands) and apply_ops.py (waits on the event
    instead of polling dict membership once). See get_or_create_ready_event
    / clear_ready_event below.
  • _journal_last_applied — [ISSUE 2 FIX, Surgery 1] per-file_uuid
    last-applied-gsid map. Replaces the single project-wide scalar
    checkpoint as the thing that decides skip-or-apply for a Journal
    entry, the same shape of fix as Issue 1's per-uuid `rev`. Shared
    between stream_bridge.py (live stream), replay.py (bootstrap) and
    apply_ops.py (secondary create-file guard).
  • _journal_pending — [ISSUE 2 FIX, Surgery 3] per-project set of gsids
    seen but not yet confirmed-applied. Used to compute a provably-safe
    Journal prune floor so janitor.py never has to trust the live,
    race-prone checkpoint scalar as proof that it's safe to delete.
  • _folder_ready_events — [ISSUE 2 FIX, Surgery 4b] per-folder_uuid
    threading.Event registry, same pattern as _transfer_ready_events.
    Lets a sharded file-CREATE worker wait for its parent CREATE_FOLDER
    to land (possibly on a different shard) instead of racing it.
  • LOCAL_GATES — [MultiGate Section 2] the calibrated admission/bandwidth/
    disk_io Gate objects (sync_engine.gate.Gate), built once by
    calibration.run_startup_calibration() via initialize_local_gates()
    below. Empty until something calls initialize_local_gates() — nothing
    does by default in this release (Section 4's throttle_monitor.py owns
    that call). _adjust_velocity() reports into LOCAL_GATES["admission"]
    for observability ONLY when it's populated; current_wait_delay /
    TRANSFER_SEMAPHORE sizing are unaffected either way.
"""
import collections
import threading
import time
from pathlib import Path

import debug_logger as log
from .config import DYNAMIC_MAX_LANES
from .utils import _get_system_headroom
from .gate import Gate
from .worker_pool import ElasticWorkerPool

# ═══════════════════════════════════════════════════════════════════════════
# MultiGate Phase 1, Section 1C — TRANSFER_SEMAPHORE on ElasticWorkerPool
# ═══════════════════════════════════════════════════════════════════════════
# Companion: MPSAS_Phase1_Developer_Guide.docx, Section 1C.
#
# TRANSFER_SEMAPHORE's INTERNALS are now an sync_engine.worker_pool.
# ElasticWorkerPool (Section 1B) instead of a bare threading.Semaphore —
# the "replace TRANSFER_SEMAPHORE's raw thread-per-file spawns with a
# persistent, resizable worker pool" step from MultiGate_Status_and_
# Roadmap.docx, Phase 1, Step 2. resize_transfer_semaphore()'s external
# name, signature, and return-value contract are all UNCHANGED from the
# pre-1C version above (still returns the new lane count, still never
# resizes below 1) — see that function's own docstring below.
#
# [STALE COMMENT, CORRECTED post-1F] This block originally (through
# v25.8E) said the acquire()/release()/`with:` surface below was needed
# because sync_ops.py "is NOT touched until Section 1E, and until then
# it still does `with transfer_pool:`". Section 1E has since landed —
# sync_ops.py no longer has a `with transfer_pool:` call site anywhere
# (confirmed by grep as of this pass); it calls transfer_pool.submit()
# instead. The semaphore-compatible surface (acquire/release/`with:`) is
# therefore genuinely unused dead code as of this release, kept only
# because nothing has actively broken by leaving it — not because
# anything still depends on it. Left in place rather than deleted in
# this pass (deleting it is a clean, independent, low-risk cleanup with
# no test-behavior implications; out of scope for the Section 1I fix
# this release actually shipped) but should be removed the next time
# this file is touched. See worker_pool.py's own module docstring for
# the matching correction.
TRANSFER_SEMAPHORE = ElasticWorkerPool("TRANSFER_SEMAPHORE", DYNAMIC_MAX_LANES)
log.info(f"[State] TRANSFER_SEMAPHORE (ElasticWorkerPool) initialised with "
         f"{DYNAMIC_MAX_LANES} permits/workers")

MIN_DELAY          = 0.05
MAX_DELAY          = 2.0
current_wait_delay = 0.5

velocity_lock  = threading.Lock()
# _current_lanes is kept as a plain module-level int, updated by
# resize_transfer_semaphore() below, in lockstep with TRANSFER_SEMAPHORE.
# current_limit — this is NOT redundant bookkeeping: existing callers
# (including tests/test_pool_split_section5c_i.py, whose Section 1C
# Acceptance Check requires it keep passing UNMODIFIED) read
# state._current_lanes directly, so this name and its behavior are frozen
# regardless of what backs TRANSFER_SEMAPHORE internally.
_current_lanes = DYNAMIC_MAX_LANES
_lane_lock     = threading.Lock()


def resize_transfer_semaphore(new_limit: int) -> int:
    """[MultiGate Section 4A; internals replaced in Section 1C] Resizes
    TRANSFER_SEMAPHORE's effective permit/worker count to new_limit. This
    is the "wire Gate 4's derived value into the real thread pool" half of
    guide 4A.2 — see throttle_monitor.py's module docstring (JUDGMENT
    CALL 1) for why this function lives here (state.py, the module that
    has always owned TRANSFER_SEMAPHORE/_current_lanes/_lane_lock) rather
    than in transfer.py as the 4A guide's prose literally says.

    [Section 1C] As of this release, TRANSFER_SEMAPHORE is an
    ElasticWorkerPool (worker_pool.py, Section 1B), not a bare
    threading.Semaphore — this function's external name, signature,
    return value, and grow/shrink behavior are all UNCHANGED from the
    pre-1C version; only what's on the other side of the call changed:

      * Growing (new_limit > current): TRANSFER_SEMAPHORE.resize() spawns
        the new persistent worker(s) AND releases the matching permit(s)
        immediately — safe, non-blocking, available to the very next
        `with TRANSFER_SEMAPHORE:` (sync_ops.py, until Section 1E) or,
        from this session onward, the very next TRANSFER_SEMAPHORE.
        submit() once something starts calling it.
      * Shrinking (new_limit < current): TRANSFER_SEMAPHORE.resize()
        absorbs the difference on its own short-lived daemon thread — a
        shrink must never stall throttle_monitor's next tick (fleet
        lease/cooldown checks) while waiting for a slow transfer to
        finish. Same non-blocking-caller contract as before 1C.

    Never resizes to 0 or fewer permits — a fully-starved pool would
    permanently stall every future upload/download, which is a worse
    failure than the throughput floor 4A.3 is meant to catch. Callers
    wanting "as slow as possible" should pass 1, not 0.
    """
    global _current_lanes
    new_limit = max(1, int(new_limit))
    with _lane_lock:
        if new_limit > _current_lanes:
            log.debug(f"[State] resize_transfer_semaphore: {_current_lanes} -> "
                      f"{new_limit} (+{new_limit - _current_lanes}, spawned/"
                      f"released immediately)")
        elif new_limit < _current_lanes:
            log.debug(f"[State] resize_transfer_semaphore: {_current_lanes} -> "
                      f"{new_limit} (-{_current_lanes - new_limit}, absorbing "
                      f"in background — may lag until in-flight transfers "
                      f"release)")
        else:
            log.debug(f"[State] resize_transfer_semaphore: no change ({new_limit})")
        _current_lanes = TRANSFER_SEMAPHORE.resize(new_limit)
    return _current_lanes


# ═══════════════════════════════════════════════════════════════════════════
# MultiGate Phase 1, Section 1D — LARGE_PAYLOAD_SEMAPHORE on ElasticWorkerPool
# ═══════════════════════════════════════════════════════════════════════════
# Companion: MPSAS_Phase1_Developer_Guide.docx, Section 1D. Same treatment
# as Section 1C immediately above, applied to LARGE_PAYLOAD_SEMAPHORE /
# resize_large_payload_semaphore() — done as its own session/its own diff
# rather than folded into 1C, because it is a second, independently-locked
# pool (own _large_lane_lock, own ElasticWorkerPool instance, own
# background shrink) and mixing both swaps into one review risks
# conflating the two pools' bugs, per the guide's own scoping for this
# section. See Section 1C's block above for the full "why a compatibility
# shim, why now, who removes it" reasoning — identical here, substituting
# "LARGE_PAYLOAD_SEMAPHORE" for "TRANSFER_SEMAPHORE" and "Section 1F" for
# "Section 1E" (apply_ops.py never used a semaphore in the first place, so
# LARGE_PAYLOAD_SEMAPHORE's shim only has to outlive sync_ops.py's
# unmodified `with transfer_pool:` call site, same as 1C, until 1E).
# ═══════════════════════════════════════════════════════════════════════════
# Section 5C‑i (v25.5C‑i) — Large-Payload Dedicated Pool
# ═══════════════════════════════════════════════════════════════════════════
# Companion: MPSAS_Section5C_Split_Developer_Guide.docx, Section 5C‑i.
# LARGE_PAYLOAD_SEMAPHORE is the second, independent concurrency pool
# 5C‑i.2 bullet 3 introduces — huge single-payload transfers now acquire
# THIS semaphore (via sync_ops.py's router, config.is_huge_payload())
# instead of competing with small-file bursts for TRANSFER_SEMAPHORE's
# permits, which is the actual bug 5C‑i.1 describes ("one Gate 4 number
# being asked to be simultaneously correct for two workloads").
#
# Lives here rather than throttle_monitor.py for the exact same reason
# TRANSFER_SEMAPHORE/_current_lanes/_lane_lock/resize_transfer_semaphore
# already do (see resize_transfer_semaphore's own docstring, JUDGMENT
# CALL 1, above): this is L1, the one layer both sync_ops.py (L3, the
# caller that acquires it) and throttle_monitor.py (L4, the caller that
# resizes it every tick) can both import without breaking the
# strictly-upward-only layering rule.
#
# JUDGMENT CALL — initial permit count: TRANSFER_SEMAPHORE starts at
# DYNAMIC_MAX_LANES (config.py's own hardware-derived "reasonable default
# until Section 4 wires in a live value" number — a real, if static,
# figure). LARGE_PAYLOAD_SEMAPHORE has no equivalent static figure to
# start from — its live sizing (throttle_monitor._derive_large_payload_
# pool_target()) depends on BASELINE_MBPS_LARGE, a number that flatly does
# not exist before calibration has run at least once this process. Rather
# than guess a starting figure with no basis, this pool starts at 1 permit
# — the same "never start optimistic" philosophy gate.Gate.current_limit
# already uses (starts at floor, guide 2.4) — and is resized to a real,
# derived value on the monitor's first tick, exactly like TRANSFER_
# SEMAPHORE already is. A large-payload transfer that happens to start
# before the first tick runs is throttled to fully-serial (1 lane), never
# blocked outright — "never resize a pool to 0 permits" (existing
# resize_transfer_semaphore rule, extended here to the new pool for the
# same reason: a fully-starved semaphore is a worse failure than a slow
# first transfer).
LARGE_PAYLOAD_SEMAPHORE = ElasticWorkerPool("LARGE_PAYLOAD_SEMAPHORE", 1)
log.info("[State] LARGE_PAYLOAD_SEMAPHORE (ElasticWorkerPool) initialised "
         "with 1 permit/worker (inert floor — Section 5C‑i's throttle_"
         "monitor tick resizes this to a real, BASELINE_MBPS_LARGE-derived "
         "value)")

# Kept in lockstep with LARGE_PAYLOAD_SEMAPHORE.current_limit by
# resize_large_payload_semaphore() below — same reason _current_lanes is
# kept as a plain int in Section 1C above: existing direct readers
# (tests/test_pool_split_section5c_i.py's
# state._current_large_lanes assertions) must keep working unmodified.
_current_large_lanes = 1
_large_lane_lock      = threading.Lock()


def resize_large_payload_semaphore(new_limit: int) -> int:
    """[Section 5C‑i; internals replaced in Section 1D] LARGE_PAYLOAD_
    SEMAPHORE's own resize function — same grow-immediate /
    shrink-absorbs-in-background shape as resize_transfer_semaphore()
    above (see that function's docstring, and its own Section 1C block,
    for the full reasoning). Deliberately a SEPARATE function with its
    own lock (_large_lane_lock), calling a SEPARATE ElasticWorkerPool
    instance (LARGE_PAYLOAD_SEMAPHORE, independent of TRANSFER_
    SEMAPHORE's own pool/lock/background-shrink-thread) — not a shared/
    parameterized helper with resize_transfer_semaphore() — a shrink of
    one pool blocking on in-flight large transfers must never contend
    for the same lock a same-tick resize of the OTHER pool needs, which
    a single shared lock would introduce as an unnecessary coupling
    between two pools 5C‑i's whole point is to make independent. This
    reasoning is unchanged by Section 1D — it now also means the two
    pools' ElasticWorkerPool instances (and their internal persistent
    worker sets) are as fully independent of each other as their old
    bare threading.Semaphore objects were.

    Never resizes to 0 or fewer permits, same rule and same reason as
    resize_transfer_semaphore().
    """
    global _current_large_lanes
    new_limit = max(1, int(new_limit))
    with _large_lane_lock:
        if new_limit > _current_large_lanes:
            log.debug(f"[State] resize_large_payload_semaphore: "
                      f"{_current_large_lanes} -> {new_limit} "
                      f"(+{new_limit - _current_large_lanes}, spawned/"
                      f"released immediately)")
        elif new_limit < _current_large_lanes:
            log.debug(f"[State] resize_large_payload_semaphore: "
                      f"{_current_large_lanes} -> {new_limit} "
                      f"(-{_current_large_lanes - new_limit}, absorbing in "
                      f"background — may lag until in-flight large "
                      f"transfers release)")
        else:
            log.debug(f"[State] resize_large_payload_semaphore: no change "
                      f"({new_limit})")
        _current_large_lanes = LARGE_PAYLOAD_SEMAPHORE.resize(new_limit)
    return _current_large_lanes


# ═══════════════════════════════════════════════════════════════════════════
# MultiGate Phase 1, Section 1J‑1 — SYNC_DISPATCH_POOL (outbound file level)
# ═══════════════════════════════════════════════════════════════════════════
# Companion: MPSAS_Phase1_DevGuide_Section1J_Subsections.docx, Subsection
# 1J‑1; MPSAS_Phase1_DevGuide_Section1J_Addendum.docx, §2.1 (pool half —
# §2.1's cutover half is Subsection 1J‑2, a separate, later session).
#
# Third, independent ElasticWorkerPool instance in this file, alongside
# TRANSFER_SEMAPHORE (Section 1C) and LARGE_PAYLOAD_SEMAPHORE (Section 1D)
# above — built from the exact same ElasticWorkerPool class (Section 1B,
# worker_pool.py), no new substrate work. Lives here rather than
# sync_ops.py for the identical L1-ownership reason TRANSFER_SEMAPHORE /
# LARGE_PAYLOAD_SEMAPHORE already do (see resize_transfer_semaphore()'s
# docstring, JUDGMENT CALL 1, above): sync_ops.py (L3, the eventual
# submitter — Subsection 1J‑2) and throttle_monitor.py (L4, the eventual
# resizer — Subsection 1J‑3) both need to reach this pool, with neither
# importing the other.
#
# Kept as a THIRD, separate pool rather than reusing TRANSFER_SEMAPHORE or
# LARGE_PAYLOAD_SEMAPHORE directly — same self-deadlock reason Section 1I
# gave for keeping DOWNLOAD_CHUNK_POOL separate from DOWNLOAD_POOL (see
# apply_ops.py's Section 1I block): once 1J‑2 lands, every SYNC_DISPATCH_
# POOL worker's task body is _upload_file_chunks(), which itself calls
# transfer_pool.submit() (TRANSFER_SEMAPHORE or LARGE_PAYLOAD_SEMAPHORE,
# Section 1E) and blocks waiting on that chunk work to finish. If file-
# level dispatch shared a pool with chunk-level dispatch, every worker
# slot could end up occupied by a file blocked on chunk work that can
# never be scheduled — a structural deadlock, not just contention.
#
# ADDITIVE ONLY, as of this subsection — nothing calls SYNC_DISPATCH_POOL
# yet. sync_ops.py's raw threading.Thread(...) call site (sync_ops.py:85)
# is untouched and still live; that cutover is Subsection 1J‑2, a
# separate later session, per the guide's "do not start subsection N+1
# until subsection N's Acceptance Check passes" rule. This file does not
# import or reference sync_ops.py — the dependency direction stays
# one-way (sync_ops -> state), same as the existing two pools.
#
# JUDGMENT CALL — initial size: get_gate4_limit() proxy, per the guide
# ("reuse as-is, the same proxy convention 1F used for DOWNLOAD_POOL —
# do not design a new target metric in this subsection"). That proxy
# function lives in throttle_monitor.py (L4), and throttle_monitor.py
# already imports FROM this module at its own top level (LOCAL_GATES,
# resize_transfer_semaphore, resize_large_payload_semaphore, ...) — a
# top-level `from .throttle_monitor import get_gate4_limit` here would
# therefore be a genuine load-time import cycle (state -> throttle_
# monitor -> state), not the merely-awkward kind. apply_ops.py hit this
# exact problem sizing DOWNLOAD_POOL (Section 1F) and solved it with a
# lazy, function-scoped import plus a DYNAMIC_MAX_LANES fallback (see
# apply_ops._initial_download_pool_limit()) — reused verbatim below
# rather than inventing a second solution, since the guide calls this
# "the same proxy convention," not merely the same target value.
def _initial_sync_dispatch_pool_limit() -> int:
    """[Section 1J‑1] Sizes SYNC_DISPATCH_POOL's starting worker count off
    get_gate4_limit(), the same proxy Section 1F used for DOWNLOAD_POOL's
    initial size (apply_ops._initial_download_pool_limit()) — see this
    block's own comment above for why the import has to be lazy and
    function-scoped rather than a top-level import.

    Defensive try/except, identical reasoning to the DOWNLOAD_POOL
    version: get_gate4_limit() itself already returns config.
    DYNAMIC_MAX_LANES until throttle_monitor's first tick has run, so
    falling back to that same constant here degrades any startup-
    ordering surprise into "identical starting number, fetched a
    different way" instead of a crash. Per sync_engine/__init__.py's
    real import order this should never actually hit the except branch —
    kept anyway because it costs nothing and this is exactly the kind of
    assumption that's cheap to guard and expensive to debug blind.
    """
    try:
        from .throttle_monitor import get_gate4_limit
        return get_gate4_limit()
    except ImportError as e:
        log.warning(f"[State][SyncDispatchPool] could not import "
                    f"get_gate4_limit() at startup ({e}) — falling back to "
                    f"DYNAMIC_MAX_LANES ({DYNAMIC_MAX_LANES}) for "
                    f"SYNC_DISPATCH_POOL's initial size.")
        return DYNAMIC_MAX_LANES


SYNC_DISPATCH_POOL = ElasticWorkerPool("SYNC_DISPATCH_POOL",
                                        _initial_sync_dispatch_pool_limit())
log.info(f"[State] SYNC_DISPATCH_POOL (ElasticWorkerPool) initialised with "
         f"{SYNC_DISPATCH_POOL.current_limit} worker(s) — get_gate4_limit() "
         f"proxy, Section 1J‑1. Nothing submits to it yet (sync_ops.py's "
         f"per-file dispatch cuts over to it in Subsection 1J‑2); not "
         f"resized by throttle_monitor.py's tick yet (Subsection 1J‑3).")

# Kept in lockstep with SYNC_DISPATCH_POOL.current_limit by
# resize_sync_dispatch_pool() below — same reason _current_lanes /
# _current_large_lanes are kept as plain module-level ints above: a
# stable, directly-readable name for tests (and any future direct
# caller) regardless of what backs SYNC_DISPATCH_POOL internally.
_current_sync_dispatch_lanes = SYNC_DISPATCH_POOL.current_limit
_sync_dispatch_lane_lock     = threading.Lock()


def resize_sync_dispatch_pool(new_limit: int) -> int:
    """[Section 1J‑1] SYNC_DISPATCH_POOL's own resize function — same
    grow-immediate / shrink-absorbs-in-background shape, same
    never-resize-to-0 floor, and same "own separate lock, own separate
    ElasticWorkerPool instance, not a shared/parameterized helper across
    pools" design as resize_transfer_semaphore() / resize_large_payload_
    semaphore() above. See resize_transfer_semaphore()'s own docstring
    for the full reasoning behind that shape — identical here,
    substituting "SYNC_DISPATCH_POOL" for "TRANSFER_SEMAPHORE": a shrink
    of one pool blocking on in-flight work must never contend for a lock
    a same-tick resize of a different pool also needs.

    Safe to call at any time, including before sync_create_file() has
    ever dispatched a file through this pool (that wiring is Subsection
    1J‑2) or before throttle_monitor.py's tick has ever resized it
    (Subsection 1J‑3) — SYNC_DISPATCH_POOL exists, fully constructed, at
    this module's import time, exactly like TRANSFER_SEMAPHORE /
    LARGE_PAYLOAD_SEMAPHORE do.

    Never resizes to 0 or fewer permits/workers, same rule and same
    reason as resize_transfer_semaphore() / resize_large_payload_
    semaphore(): a fully-starved pool would permanently stall every
    future file dispatch once 1J‑2 wires it into sync_create_file(),
    which is a worse failure than a throughput floor.
    """
    global _current_sync_dispatch_lanes
    new_limit = max(1, int(new_limit))
    with _sync_dispatch_lane_lock:
        if new_limit > _current_sync_dispatch_lanes:
            log.debug(f"[State] resize_sync_dispatch_pool: "
                      f"{_current_sync_dispatch_lanes} -> {new_limit} "
                      f"(+{new_limit - _current_sync_dispatch_lanes}, spawned/"
                      f"released immediately)")
        elif new_limit < _current_sync_dispatch_lanes:
            log.debug(f"[State] resize_sync_dispatch_pool: "
                      f"{_current_sync_dispatch_lanes} -> {new_limit} "
                      f"(-{_current_sync_dispatch_lanes - new_limit}, "
                      f"absorbing in background — may lag until in-flight "
                      f"file dispatches release)")
        else:
            log.debug(f"[State] resize_sync_dispatch_pool: no change "
                      f"({new_limit})")
        _current_sync_dispatch_lanes = SYNC_DISPATCH_POOL.resize(new_limit)
    return _current_sync_dispatch_lanes


# ═══════════════════════════════════════════════════════════════════════════
# MultiGate Section 2 — Per-Device Gates & Calibration
# ═══════════════════════════════════════════════════════════════════════════
# LOCAL_GATES holds the three calibrated local AIMD gates (admission,
# bandwidth, disk_io) once initialize_local_gates() has been called. It
# starts empty at import time only because this module must not perform
# real Drive network calls as a side effect of merely being imported
# (nearly every module in the app transitively imports state.py) —
# calibration has to be triggered by an explicit call, not module load.
# That call happens by default in this release: throttle_monitor.py's
# start_monitor() calls initialize_local_gates() at the start of every
# monitor run, and threads.py:81 calls start_monitor() unconditionally on
# every server start. So LOCAL_GATES is empty only in the brief window
# between process start and that first call completing, not permanently.
LOCAL_GATES: dict = {}
_local_gates_lock = threading.Lock()

# ── Section 5C‑ii addition ──────────────────────────────────────────────────
# The fresh, per-device large-payload baseline calibration.py's
# run_startup_calibration() measures this run — alongside LOCAL_GATES,
# populated by the same initialize_local_gates() call below, for the same
# reason: state.py is the one place already trusted to turn calibration.py's
# (L1) raw output into live shared state that an L4 module (throttle_monitor)
# can read without importing calibration.py directly for something that
# isn't itself a Gate object.
#
# JUDGMENT CALL: the 5C‑ii guide's own "files this sub-section needs" list
# (upload only these to keep the chat small) names calibration.py, config.py,
# and throttle_monitor.py (read-only) — not state.py. That list is written
# for a hypothetical fresh, context-limited chat session; this session
# already had the whole codebase loaded, and BASELINE_MBPS_LARGE cannot
# reach throttle_monitor.py at all without crossing the L1→L4 layer boundary
# somewhere, which only an L1-or-higher module already on both sides
# (state.py, exactly like it already does for LOCAL_GATES) can do without
# calibration.py importing something above it. Flagging this explicitly
# rather than silently touching a file the guide didn't list.
#
# None until initialize_local_gates() has run at least once this process, or
# if Drive was unavailable during that run's large-payload probe. Never
# carried over from a previous boot (5C‑ii.2: recomputed fresh every
# calibration pass) — force=True recalibration below overwrites this the
# same way it overwrites LOCAL_GATES.
LOCAL_BASELINE_MBPS_LARGE = None


def get_local_baseline_mbps_large():
    """Current fresh-calibration large-payload baseline (MB/s), or None if
    calibration hasn't run yet this process, or Drive was unavailable during
    the large-payload probe on the last run. throttle_monitor.py combines
    this with its own rolling learned baseline and uses whichever of the
    two is more conservative — see that module's
    _current_baseline_mbps_large()."""
    return LOCAL_BASELINE_MBPS_LARGE


def initialize_local_gates(force: bool = False) -> dict:
    """Runs the Section 2 startup calibration pass (calibration.py) and
    populates LOCAL_GATES with real, device-calibrated Gate objects.

    Idempotent by default (force=False): calling this more than once is a
    no-op after the first successful call, since guide 2.4 says calibration
    runs once per process start, and repeated real Drive round-trips on
    every call site would be wasteful/surprising. Pass force=True to
    recalibrate deliberately (e.g. after confirming Drive access came back
    up following the "Bandwidth baseline unavailable" fallback warning).

    Does NOT touch TRANSFER_SEMAPHORE or current_wait_delay — populating
    LOCAL_GATES has no effect on live transfer concurrency by itself. That
    wiring (Gate 4's derived value sizing the executor) is Section 4's job.
    """
    # Local import: keeps calibration.py's (and therefore drive_client.py's
    # lazily-imported Google API libraries') import cost out of state.py's
    # module-load path entirely, so `import sync_engine` stays cheap even
    # when nobody ever calls this function.
    from . import calibration

    with _local_gates_lock:
        if LOCAL_GATES and not force:
            log.debug("[State][MultiGate] initialize_local_gates: already "
                      "initialized, skipping (pass force=True to recalibrate)")
            return LOCAL_GATES
        log.info("[State][MultiGate] initialize_local_gates: running Section 2 "
                 "startup calibration ...")
        result = calibration.run_startup_calibration()
        LOCAL_GATES.clear()
        LOCAL_GATES.update(result["gates"])
        # Section 5C‑ii: carry this run's fresh large-payload baseline
        # across to throttle_monitor.py the same way LOCAL_GATES already
        # carries the three Gate objects — global rebind (not update-in-
        # place; there's no container to mutate for a single scalar/None).
        global LOCAL_BASELINE_MBPS_LARGE
        LOCAL_BASELINE_MBPS_LARGE = result.get("baseline_mbps_large")
        log.info(f"[State][MultiGate] initialize_local_gates: LOCAL_GATES "
                 f"populated with {list(LOCAL_GATES.keys())}, "
                 f"LOCAL_BASELINE_MBPS_LARGE="
                 f"{'n/a' if LOCAL_BASELINE_MBPS_LARGE is None else f'{LOCAL_BASELINE_MBPS_LARGE:.2f}MB/s'}")
        return LOCAL_GATES

# ═══════════════════════════════════════════════════════════════════════════
# MultiGate Section 4A — per-chunk gate reporting & completion tracking
# ═══════════════════════════════════════════════════════════════════════════
# Both functions below are conceptually throttle_monitor.py's (L4) — see
# that module's docstring for the guide references — but live here because
# their callers (sync_ops.py, apply_ops.py) are L3 and the project's
# layering rule is strictly upward-only. state.py already owns LOCAL_GATES,
# so it already had everything report_chunk_result needs; the completion
# deques are new but follow the same "shared mutable state lives in
# state.py, guarded by a lock defined in state.py" convention as
# everything else in this file (LIVE_STATE, LOCAL_GATES, TRANSFER_SEMAPHORE).
# throttle_monitor.py re-exports both names for API discoverability.
from .config import GATE_NAMES as _GATE_NAMES


def report_chunk_result(gate_name: str, ok: bool, latency_ms: float) -> None:
    """One-directional reporting call FROM sync_ops.py/apply_ops.py INTO
    the relevant local gate's window (guide 4A.2). Deliberately one-way —
    this is not a cross-call between sync_ops and apply_ops (Golden Rule 3,
    sync_engine_developer_guide.docx), it's a leaf write into gate.py's
    own window (collections.deque).

    No-op if LOCAL_GATES doesn't have this gate yet (calibration/monitor
    not started) — matches gate.py's "nothing acts on evaluate() output
    yet" default and keeps this call site safe to land in this release
    without changing behavior until throttle_monitor.start_monitor() is
    actually running.
    """
    if gate_name not in _GATE_NAMES:
        log.warning(f"[State] report_chunk_result: '{gate_name}' is not one "
                    f"of config.GATE_NAMES — check for a typo at the call "
                    f"site before this report is silently dropped.")
        return
    gate = LOCAL_GATES.get(gate_name)
    if gate is None:
        return
    gate.record_sample(ok, latency_ms)


_completion_lock             = threading.Lock()
_file_completions            = collections.deque()   # (monotonic_ts, chunk_count)
_bytes_completions           = collections.deque()   # (monotonic_ts, byte_count) — large-payload MB/s
_COMPLETION_HISTORY_SECONDS  = 3600   # prune anything older than any tick window needs


def record_file_completed(chunk_count: int = 1, byte_count: int = 0) -> None:
    """Called once per successfully-completed file transfer (guide 4A.3's
    rolling files/hour needs a source of truth for "completed" — this is
    it). Live in this release: throttle_monitor.py's _run_tick() reads
    this data every tick via get_recent_completions() (see
    _rolling_window_stats()), since start_monitor() runs by default.
    Appends to an in-memory deque, pruned lazily on read.
    """
    now = time.monotonic()
    with _completion_lock:
        _file_completions.append((now, max(1, int(chunk_count))))
        if byte_count:
            _bytes_completions.append((now, int(byte_count)))
        cutoff = now - _COMPLETION_HISTORY_SECONDS
        while _file_completions and _file_completions[0][0] < cutoff:
            _file_completions.popleft()
        while _bytes_completions and _bytes_completions[0][0] < cutoff:
            _bytes_completions.popleft()


def get_recent_completions(window_seconds: float):
    """Returns (recent_chunk_counts: list[int], recent_byte_counts: list[int])
    for completions recorded within the last window_seconds. Read-only
    snapshot for throttle_monitor.py's rolling-stats computation — callers
    outside state.py should not touch _file_completions/_bytes_completions
    directly (same convention as LIVE_STATE/LOCAL_GATES: read via an
    accessor, don't reach into the deque yourself).
    """
    now = time.monotonic()
    cutoff = now - window_seconds
    with _completion_lock:
        recent_files = [c for ts, c in _file_completions if ts >= cutoff]
        recent_bytes = [b for ts, b in _bytes_completions if ts >= cutoff]
    return recent_files, recent_bytes


LIVE_STATE = {
    "registered": [],
    "online":     [],
    "offline":    [],
    "projects":   {},
}

PROJECT_SYNC_STATE: dict = {}
PROJECT_SYNC_LOCK  = threading.Lock()


def _ensure_project_state(project_name: str):
    log.debug(f"[State] _ensure_project_state: checking '{project_name}' ...")
    with PROJECT_SYNC_LOCK:
        if project_name not in PROJECT_SYNC_STATE:
            PROJECT_SYNC_STATE[project_name] = {
                "inventory": {},
                "journal":   {},
                "transfer":  {},
            }
            log.info(f"[State] _ensure_project_state: created fresh PROJECT_SYNC_STATE "
                     f"entry for '{project_name}'")
        else:
            log.debug(f"[State] _ensure_project_state: '{project_name}' already tracked")


_RECEIVER_WRITTEN: set[str] = set()
_RECEIVER_WRITTEN_LOCK = threading.Lock()


def _mark_receiver_path(path: Path):
    key = str(path).lower()
    with _RECEIVER_WRITTEN_LOCK:
        _RECEIVER_WRITTEN.add(key)
    log.debug(f"[State][ReceiverGuard] MARKED as receiver-written: {path} "
              f"(set size now {len(_RECEIVER_WRITTEN)}) — the local watcher will "
              f"ignore the filesystem event this write is about to trigger")


def _unmark_receiver_path(path: Path):
    key = str(path).lower()
    with _RECEIVER_WRITTEN_LOCK:
        had_it = key in _RECEIVER_WRITTEN
        _RECEIVER_WRITTEN.discard(key)
    log.debug(f"[State][ReceiverGuard] UNMARKED receiver-written: {path} "
              f"(was present={had_it}, set size now {len(_RECEIVER_WRITTEN)})")


def _is_receiver_path(path: Path) -> bool:
    key = str(path).lower()
    with _RECEIVER_WRITTEN_LOCK:
        result = key in _RECEIVER_WRITTEN
    log.debug(f"[State][ReceiverGuard] CHECK is_receiver_path({path}) -> {result}")
    return result


# ─── FIX 10: Sender-side in-flight upload tracker ─────────────────────────────
# Root cause of the double-fire redundant upload bug: watchdog fires a
# `Created` event AND a `Modified` event for the same brand-new file almost
# simultaneously. sync_create_file()'s multi-server branch hands the file
# off to a background upload thread and returns immediately WITHOUT writing
# the new file into the local RAM inventory (that only happens once the
# background thread finishes and pushes to Firebase). So when the second
# event arrives a few milliseconds later, the "is this already tracked?"
# scan in _trigger_sync checks that same not-yet-updated inventory, finds
# nothing, and fires a second, fully independent upload of the same file.
#
# Fix: the instant _trigger_sync decides to start a new sync for a path, it
# marks that path as "in flight" here — synchronously, before any thread is
# spawned. Every later event for that same path (Created, Modified, or a
# duplicate Created) checks this set first and is skipped for free, with no
# dependency on inventory replication timing at all. The mark is cleared
# only once the upload actually finishes (success, partial failure, or
# exception) so a genuine later edit to the same path is not lost.
#
# Each entry also stores a timestamp so a stale mark (e.g. process crash
# mid-upload before a previous run) can never permanently block future
# syncs of that path — _reap_stale_sender_marks() is called from the
# Janitor cycle to clear anything older than _SENDER_UPLOAD_STALE_AFTER.
_SENDER_UPLOADING: dict[str, float] = {}
_SENDER_UPLOADING_LOCK = threading.Lock()
_SENDER_UPLOAD_STALE_AFTER = 20 * 60  # 20 minutes — matches download timeout


def _mark_sender_uploading(path_key: str):
    with _SENDER_UPLOADING_LOCK:
        _SENDER_UPLOADING[path_key] = time.time()
        in_flight_count = len(_SENDER_UPLOADING)
    log.debug(f"[State][SenderGuard] MARKED in-flight upload: {path_key} "
              f"({in_flight_count} upload(s) currently in flight)")


def _unmark_sender_uploading(path_key: str):
    with _SENDER_UPLOADING_LOCK:
        started_at = _SENDER_UPLOADING.pop(path_key, None)
        in_flight_count = len(_SENDER_UPLOADING)
    if started_at is not None:
        elapsed = time.time() - started_at
        log.debug(f"[State][SenderGuard] UNMARKED in-flight upload: {path_key} "
                  f"(was in flight {elapsed:.2f}s, {in_flight_count} remaining)")
    else:
        log.debug(f"[State][SenderGuard] UNMARK requested for {path_key} but it was "
                  f"not tracked (already cleared or never marked)")


def _is_sender_uploading(path_key: str) -> bool:
    with _SENDER_UPLOADING_LOCK:
        result = path_key in _SENDER_UPLOADING
    log.debug(f"[State][SenderGuard] CHECK is_sender_uploading({path_key}) -> {result}")
    return result


def _reap_stale_sender_marks():
    """Safety net: clears any in-flight mark older than 20 minutes so a
    crashed/aborted upload thread can never permanently block future
    syncs of that path. Called once per Janitor cycle."""
    log.debug("[State][SenderGuard] _reap_stale_sender_marks: scanning for stale marks "
              f"(threshold={_SENDER_UPLOAD_STALE_AFTER}s) ...")
    now = time.time()
    with _SENDER_UPLOADING_LOCK:
        stale = [k for k, ts in _SENDER_UPLOADING.items()
                 if now - ts > _SENDER_UPLOAD_STALE_AFTER]
        for k in stale:
            age = now - _SENDER_UPLOADING[k]
            log.debug(f"[State][SenderGuard] Reaping stale mark: {k} (age={age:.0f}s)")
            _SENDER_UPLOADING.pop(k, None)
    if stale:
        log.warning(f"[Watcher] Reaped {len(stale)} stale in-flight upload mark(s).")
    else:
        log.debug("[State][SenderGuard] _reap_stale_sender_marks: nothing to reap")


_gui_root     = None
_gui_callback = None


def set_gui_root(root):
    global _gui_root
    _gui_root = root
    log.debug(f"[State][GUI] set_gui_root: root={root!r}")


def set_gui_callback(cb):
    global _gui_callback
    _gui_callback = cb
    log.debug(f"[State][GUI] set_gui_callback: callback={getattr(cb, '__name__', cb)!r}")


_last_gui_update = 0.0
_gui_lock        = threading.Lock()


def _fire_gui_update():
    global _last_gui_update
    with _gui_lock:
        now = time.time()
        since_last = now - _last_gui_update
        if since_last < 0.5:
            log.debug(f"[State][GUI] _fire_gui_update: throttled (only {since_last:.2f}s "
                      f"since last refresh, need >=0.5s)")
            return
        if _gui_callback and _gui_root:
            try:
                _last_gui_update = now
                _gui_root.after(0, _gui_callback)
                log.debug("[State][GUI] _fire_gui_update: scheduled callback via root.after(0, ...)")
            except Exception as e:
                log.warning(f"[State][GUI] _fire_gui_update: root.after() raised {e} "
                            f"— GUI may be closing/destroyed")
        else:
            log.debug("[State][GUI] _fire_gui_update: skipped — GUI root/callback not registered yet "
                      f"(root set={_gui_root is not None}, callback set={_gui_callback is not None})")


def _adjust_velocity(work_done: bool):
    global current_wait_delay
    t0 = time.monotonic()
    headroom = _get_system_headroom()
    sample_latency_ms = (time.monotonic() - t0) * 1000.0
    with velocity_lock:
        before = current_wait_delay
        if work_done and headroom > 0.4:
            current_wait_delay = max(MIN_DELAY, current_wait_delay - 0.1)
        elif not work_done or headroom < 0.2:
            current_wait_delay = min(MAX_DELAY, current_wait_delay + 0.3)
        if current_wait_delay != before:
            log.debug(f"[State][Velocity] _adjust_velocity(work_done={work_done}, "
                      f"headroom={headroom:.2f}): delay {before:.2f}s -> {current_wait_delay:.2f}s")
        else:
            log.debug(f"[State][Velocity] _adjust_velocity(work_done={work_done}, "
                      f"headroom={headroom:.2f}): delay unchanged at {current_wait_delay:.2f}s")

    # ── MultiGate Section 2 (guide 2.1) ─────────────────────────────────────
    # "Gate 0 (Admission) formalizes and extends _adjust_velocity's headroom
    # check into a full AIMD gate." Observability-only extension: if
    # LOCAL_GATES has been populated (initialize_local_gates() was called —
    # not the default in this release), record this same headroom check as
    # a sample into the admission gate's window so its evaluate() output is
    # meaningful once Section 4 starts calling it. This branch NEVER changes
    # current_wait_delay or TRANSFER_SEMAPHORE — it only feeds the gate's
    # window for later use.
    #
    # "ok"/"latency_ms" interpretation for a CPU/RAM sensor gate isn't
    # defined by the guide (record_sample's contract was written generically
    # for all three local gates — guide 2.2). This uses the same <0.2
    # threshold _adjust_velocity already treats as "bad" for ok, and the
    # wall-clock cost of the headroom sample itself for latency_ms, as the
    # closest analogous signal available here. Flagged for Section 4 review
    # alongside the other interpretive choices in calibration.py.
    admission_gate = LOCAL_GATES.get("admission")
    if admission_gate is not None:
        admission_gate.record_sample(ok=(headroom >= 0.2), latency_ms=sample_latency_ms)


# ─── Live Firebase stream handles ─────────────────────────────────────────
# Shared by infra_stream.py (infrastructure streams) and stream_bridge.py
# (per-project journal/transfer streams) — both append listener handles here
# so stop_all_streams() can close every stream from one place, regardless of
# which module subscribed it.
_active_listeners: list = []


# ═══════════════════════════════════════════════════════════════════════════
# ISSUE 1 FIX — Surgery 1: event signal instead of polling
# ═══════════════════════════════════════════════════════════════════════════
# Root cause of the "Janitor was too fast" false-abort bug: the Transfer
# entry for a file_uuid is written asynchronously by a single background
# worker (stream_bridge._transfer_queue_worker), while the download thread
# that needs that entry (apply_ops._download_file_chunks) used to check for
# it exactly once, with no retry — a guess about timing that only held up
# under light load. Under a large burst the worker falls behind and the
# guess fails, aborting a transfer that was actually still in flight.
#
# Fix: replace the guess with a guarantee. Every file_uuid gets its own
# threading.Event. The worker that merges a Transfer entry into
# PROJECT_SYNC_STATE sets that event the instant it's done; the download
# thread waits on the event (bounded, with a timeout) instead of polling a
# dict once and giving up.
#
# Per Rule 4 in the developer guide: this is a dict of Event objects, always
# mutated in place (created/popped by key), never reassigned wholesale — so
# it survives static `from .state import ...` imports correctly across
# every module that uses it (apply_ops.py, stream_bridge.py).
_transfer_ready_events: dict[str, threading.Event] = {}
_transfer_ready_lock = threading.Lock()


def get_or_create_ready_event(file_uuid: str) -> threading.Event:
    """Returns the threading.Event for file_uuid, creating it if this is the
    first time anyone has asked for it. Safe to call from multiple threads/
    modules — the dict is only ever mutated in place, never reassigned, so
    every caller always sees the same Event object for a given file_uuid.

    Must be called (by apply_ops.py) the moment the ghost shell is
    allocated, before the download thread starts, so there is never a
    window where the event doesn't exist yet for a file_uuid that's about
    to be waited on.
    """
    with _transfer_ready_lock:
        ev = _transfer_ready_events.get(file_uuid)
        if ev is None:
            ev = threading.Event()
            _transfer_ready_events[file_uuid] = ev
            log.debug(f"[State][ReadyEvent] Created new ready-event for file_uuid={file_uuid} "
                      f"({len(_transfer_ready_events)} tracked)")
        else:
            log.debug(f"[State][ReadyEvent] Reusing existing ready-event for file_uuid={file_uuid} "
                      f"(is_set={ev.is_set()})")
        return ev


def clear_ready_event(file_uuid: str):
    """Drops the tracked Event for file_uuid once a download finishes
    (success or final abort), so the registry doesn't grow unbounded across
    a long session. Safe to call even if no event was ever created for this
    file_uuid."""
    with _transfer_ready_lock:
        existed = _transfer_ready_events.pop(file_uuid, None) is not None
    log.debug(f"[State][ReadyEvent] clear_ready_event(file_uuid={file_uuid}) -> existed={existed} "
              f"({len(_transfer_ready_events)} remaining tracked)")


# ═══════════════════════════════════════════════════════════════════════════
# ISSUE 2 FIX — Surgery 1: per-uuid Journal gate
# ═══════════════════════════════════════════════════════════════════════════
# Root cause of the "one shared clipboard for every table" bug: every
# incoming Journal entry, regardless of which file it belongs to, used to be
# gated against ONE project-wide scalar (journal.get_checkpoint(project)).
# A fast, unrelated file finishing first could push that scalar ahead of a
# slower file's still-legitimately-new entry, which then looked "already
# past checkpoint" and was silently dropped forever — the exact same shape
# of bug Issue 1 already fixed once on the Transfer side with a per-uuid
# `rev`. This is that same fix, applied to the Journal path: every
# file_uuid gets its own monotonic last-applied-gsid, so a file's fate only
# ever depends on its own history.
#
# Per Rule 1: this is shared cross-module state (read/written by
# stream_bridge.py, replay.py, and apply_ops.py), so it lives here, not
# bolted onto any one of those modules directly. Per Rule 2: always
# mutated in place (dict key assignment), never reassigned, so it survives
# static `from .state import ...` imports in every module that uses it.
_journal_last_applied: dict[str, str] = {}
_journal_last_applied_lock = threading.Lock()


def get_last_applied_gsid(file_uuid: str) -> str:
    """Returns the highest gsid ever confirmed-applied for this file_uuid
    specifically (empty string if none yet). Never influenced by any other
    file_uuid's progress."""
    with _journal_last_applied_lock:
        result = _journal_last_applied.get(file_uuid, "")
    log.debug(f"[State][JournalGate] get_last_applied_gsid({file_uuid}) -> {result!r}")
    return result


def set_last_applied_gsid(file_uuid: str, gsid: str):
    """Advances file_uuid's own last-applied-gsid — monotonically, and
    ONLY compared against that same file_uuid's own previous value. Never
    compared against, or allowed to influence, any other file_uuid."""
    if not file_uuid:
        log.debug(f"[State][JournalGate] set_last_applied_gsid: empty file_uuid, "
                  f"nothing to track (gsid={gsid!r})")
        return
    with _journal_last_applied_lock:
        previous = _journal_last_applied.get(file_uuid, "")
        if gsid > previous:
            _journal_last_applied[file_uuid] = gsid
            log.debug(f"[State][JournalGate] set_last_applied_gsid({file_uuid}): "
                      f"{previous!r} -> {gsid!r} ({len(_journal_last_applied)} uuid(s) tracked)")
        else:
            log.debug(f"[State][JournalGate] set_last_applied_gsid({file_uuid}): "
                      f"gsid={gsid!r} <= existing {previous!r} — not regressing")


# ═══════════════════════════════════════════════════════════════════════════
# ISSUE 2 FIX — Surgery 3: provably-safe Journal prune floor
# ═══════════════════════════════════════════════════════════════════════════
# The Janitor used to trust the live resume-bookmark scalar as proof that
# "every device has applied everything below this gsid" — but Surgery 1
# makes that assumption explicitly false on purpose: a device's checkpoint
# can legitimately sit ahead of an entry that hasn't been applied yet for a
# straggling file. Pruning Journal entries on that basis risks permanently
# deleting a gsid before it was ever applied anywhere, with no journal
# history left for reconciliation.py to recover from.
#
# Fix: track, per project, the set of gsids this device has SEEN (arrived
# via the live stream or fetched during replay) but not yet
# confirmed-applied. The safe prune floor is never higher than the
# smallest still-outstanding gsid in that set.
_journal_pending: dict[str, set] = {}
_journal_pending_lock = threading.Lock()


def mark_journal_seen(project: str, gsid: str):
    """Records that this device has seen gsid for `project` (arrived via
    the live stream or the replay fetch) but has not yet confirmed it as
    applied. Must be paired with a later mark_journal_confirmed() call —
    success, skip (duplicate/self-echo), or failure alike — so the pending
    set never grows unbounded and never leaves a gsid permanently "stuck"
    outstanding."""
    with _journal_pending_lock:
        pending = _journal_pending.setdefault(project, set())
        pending.add(gsid)
        size = len(pending)
    log.debug(f"[State][JournalPending] mark_journal_seen({project}, gsid={gsid}) "
              f"-> {size} gsid(s) outstanding for this project")


def mark_journal_confirmed(project: str, gsid: str):
    """Marks gsid as no longer outstanding for `project` — called whether
    the entry was actually applied, skipped as a duplicate/self-echo, or
    failed with an exception (a failed entry still needs a future replay
    pass to pick it up; it must not block the prune floor forever on this
    device alone, since a stuck-forever floor is a stability regression of
    its own)."""
    with _journal_pending_lock:
        pending = _journal_pending.get(project)
        had_it = bool(pending and gsid in pending)
        if pending is not None:
            pending.discard(gsid)
        size = len(pending) if pending else 0
    log.debug(f"[State][JournalPending] mark_journal_confirmed({project}, gsid={gsid}) "
              f"-> had_it={had_it}, {size} gsid(s) still outstanding")


def get_safe_prune_floor(project: str, fallback: str) -> str:
    """Returns the highest gsid it is provably safe to prune Journal
    entries below: never higher than the smallest gsid still outstanding
    for `project`. If nothing is outstanding, falls back to `fallback`
    (the caller's own resume-bookmark checkpoint — the highest gsid seen
    so far with nothing left pending)."""
    with _journal_pending_lock:
        pending = _journal_pending.get(project)
        floor = min(pending) if pending else fallback
    log.debug(f"[State][JournalPending] get_safe_prune_floor({project}, "
              f"fallback={fallback!r}) -> {floor!r} "
              f"({len(pending) if pending else 0} gsid(s) outstanding)")
    return floor


# ═══════════════════════════════════════════════════════════════════════════
# ISSUE 2 FIX — Surgery 4b: folder-ready gate
# ═══════════════════════════════════════════════════════════════════════════
# Side effect of Surgery 4's Journal shard-pool consolidation: sharding
# Journal events by file_uuid means a file's CREATE and its parent folder's
# CREATE_FOLDER can land on different shards and run concurrently, so a
# file could be processed before its own parent folder exists on disk —
# a brand-new race, self-inflicted by the consolidation, same pattern as
# _transfer_ready_events / get_or_create_ready_event above.
_folder_ready_events: dict[str, threading.Event] = {}
_folder_ready_lock = threading.Lock()


def get_or_create_folder_ready_event(folder_uuid: str) -> threading.Event:
    """Returns the threading.Event for folder_uuid, creating it if this is
    the first time anyone has asked for it. The folder worker .set()s this
    once CREATE_FOLDER has actually been applied; a file-CREATE shard
    worker waits on it (bounded) when the file's parent isn't in local
    inventory yet."""
    with _folder_ready_lock:
        ev = _folder_ready_events.get(folder_uuid)
        if ev is None:
            ev = threading.Event()
            _folder_ready_events[folder_uuid] = ev
            log.debug(f"[State][FolderReady] Created new ready-event for folder_uuid={folder_uuid} "
                      f"({len(_folder_ready_events)} tracked)")
        else:
            log.debug(f"[State][FolderReady] Reusing existing ready-event for folder_uuid={folder_uuid} "
                      f"(is_set={ev.is_set()})")
        return ev
