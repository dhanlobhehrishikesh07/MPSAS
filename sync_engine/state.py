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
import threading
import time
from pathlib import Path

import debug_logger as log
from .config import DYNAMIC_MAX_LANES
from .utils import _get_system_headroom
from .gate import Gate

TRANSFER_SEMAPHORE = threading.Semaphore(DYNAMIC_MAX_LANES)
log.info(f"[State] TRANSFER_SEMAPHORE initialised with {DYNAMIC_MAX_LANES} permits")

MIN_DELAY          = 0.05
MAX_DELAY          = 2.0
current_wait_delay = 0.5

velocity_lock  = threading.Lock()
_current_lanes = DYNAMIC_MAX_LANES
_lane_lock     = threading.Lock()

# ═══════════════════════════════════════════════════════════════════════════
# MultiGate Section 2 — Per-Device Gates & Calibration
# ═══════════════════════════════════════════════════════════════════════════
# LOCAL_GATES holds the three calibrated local AIMD gates (admission,
# bandwidth, disk_io) once initialize_local_gates() has been called. It is
# deliberately empty by default: per guide 2.4, calibration is meant to run
# "once per process start, before the monitor loop begins" — but the monitor
# loop (throttle_monitor.py) doesn't exist until Section 4, and this file
# must not perform real Drive network calls as a side effect of merely being
# imported (nearly every module in the app transitively imports state.py).
# Section 4's throttle_monitor.py is the intended caller of
# initialize_local_gates(), at the point the real monitor loop starts.
#
# Until that call happens, LOCAL_GATES stays empty and _adjust_velocity()
# below behaves exactly as it did before this section (verified via the
# zero-behavior-change check in CHANGES_v25.2.md).
LOCAL_GATES: dict = {}
_local_gates_lock = threading.Lock()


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
        log.info(f"[State][MultiGate] initialize_local_gates: LOCAL_GATES "
                 f"populated with {list(LOCAL_GATES.keys())}")
        return LOCAL_GATES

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
