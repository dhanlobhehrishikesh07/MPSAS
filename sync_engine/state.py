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
"""
import threading
import time
from pathlib import Path

import debug_logger as log
from .config import DYNAMIC_MAX_LANES
from .utils import _get_system_headroom

TRANSFER_SEMAPHORE = threading.Semaphore(DYNAMIC_MAX_LANES)
log.info(f"[State] TRANSFER_SEMAPHORE initialised with {DYNAMIC_MAX_LANES} permits")

MIN_DELAY          = 0.05
MAX_DELAY          = 2.0
current_wait_delay = 0.5

velocity_lock  = threading.Lock()
_current_lanes = DYNAMIC_MAX_LANES
_lane_lock     = threading.Lock()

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
    headroom = _get_system_headroom()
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


# ─── Live Firebase stream handles ─────────────────────────────────────────
# Shared by infra_stream.py (infrastructure streams) and stream_bridge.py
# (per-project journal/transfer streams) — both append listener handles here
# so stop_all_streams() can close every stream from one place, regardless of
# which module subscribed it.
_active_listeners: list = []
