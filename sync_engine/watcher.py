"""
sync_engine.watcher
──────────────────────
Layer L4 — Orchestration: the OS-level file watcher.

One `_ProjectWatcher` instance runs per open project, listening to real
watchdog filesystem events (not polling) and turning local edits into
sync_ops calls — with the anti-loop guards from state.py checked first so
files written by the *receiver* side are never re-uploaded.
"""
import threading
from pathlib import Path

from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
import debug_logger as log

from .config import SERVER_DIR, STAGING_FILE_SUFFIX
from .state import (
    _is_receiver_path, _is_sender_uploading,
    _mark_sender_uploading, _unmark_sender_uploading,
)
from .inventory import get_local_inventory, _get_or_create_folder_uuid, find_uuid_by_name
from .sync_ops import sync_create_folder, sync_create_file, sync_delete
from .readiness import gate_before_dispatch

_watchers: dict = {}

# SURGERY (Issue: concurrent-write race, same family as inventory.py's
# disk-serialization race): _watchers is a plain dict touched from at least
# two thread contexts — the ProjectDiscovery thread calling
# start_project_watcher() as new projects appear, and whatever thread calls
# stop_project_watchers() (main/GUI shutdown). Previously neither read nor
# write was guarded, so an add landing mid-iteration of stop_project_watchers()
# could raise "dictionary changed size during iteration" exactly like the
# inventory bug did. Fix: one lock guards EVERY touch of _watchers, including
# the full iteration in stop_project_watchers(), not just single-item writes.
_watchers_lock = threading.Lock()

class _ProjectWatcher(FileSystemEventHandler):
    """
    OS-event-driven watcher.
    FIX 1: _trigger_sync now snapshots the inventory before iterating so that
    concurrent modifications from download threads never cause RuntimeError
    "dictionary changed size during iteration".

    FIX 3: Checks _RECEIVER_WRITTEN before any processing so files being
    written by the apply/download path are silently skipped and NOT re-uploaded.
    """

    def __init__(self, project: str, stop_event: threading.Event):
        self.project   = project
        self.stop_event = stop_event
        self.observer  = Observer()
        self.proj_dir  = SERVER_DIR / project

    def run(self):
        log.info(f"[Watcher] OS-Event hooks active for: {self.project}")
        try:
            self.observer.schedule(self, str(self.proj_dir), recursive=True)
            self.observer.start()
            while not self.stop_event.is_set():
                self.stop_event.wait(1.0)
            self.observer.stop()
            self.observer.join()
        except Exception as e:
            log.error(f"[Watcher:{self.project}] Runtime error: {e}", exc_info=True)
        log.info(f"[Watcher] Stopped for project: {self.project}")

    def on_created(self, event):
        path = Path(event.src_path)
        if self._is_hidden(path):
            log.debug(f"[Watcher] Ignoring hidden/system path (created): {path.name}")
            return
        # FIX 3: skip receiver-written paths
        if _is_receiver_path(path):
            log.debug(f"[Watcher] Skipping receiver-written: {path.name}")
            return
        log.info(f"[Watcher] OS_EVENT: Created -> {path.name}")
        self._trigger_sync(path)

    def on_modified(self, event):
        if event.is_directory:
            return
        path = Path(event.src_path)
        if self._is_hidden(path):
            return
        # FIX 3: skip receiver-written paths
        if _is_receiver_path(path):
            log.debug(f"[Watcher] Skipping receiver-written (modified): {path.name}")
            return
        log.info(f"[Watcher] OS_EVENT: Modified -> {path.name}")
        self._trigger_sync(path)

    def on_deleted(self, event):
        path = Path(event.src_path)
        if self._is_hidden(path):
            return
        if _is_receiver_path(path):
            log.debug(f"[Watcher] Skipping receiver-written (deleted): {path.name}")
            return
        log.info(f"[Watcher] OS_EVENT: Deleted -> {path.name}")
        self._handle_delete(path)

    def _trigger_sync(self, path: Path):
        # FIX 10: in-flight guard closes the double-fire redundant-upload bug.
        # watchdog fires Created AND Modified for the same brand-new file
        # almost simultaneously; the inventory-based check below can't catch
        # the second event because the local inventory isn't updated until
        # the (possibly slow, network-bound) upload finishes. This check has
        # no such lag — it's a synchronous, in-memory flag set the instant
        # the first event starts a sync for this path.
        path_key = str(path).lower()
        if _is_sender_uploading(path_key):
            log.debug(f"[Watcher] Skipping duplicate event for in-flight upload: {path.name}")
            return

        try:
            parent_uuid = self._get_parent_uuid(path)

            # SURGERY: O(1) smart-shelf lookup replaces the old per-event
            # linear scan over the whole inventory. This scan was the
            # original bottleneck (O(n) per event / O(n^2) per burst) that
            # let the watcher's single dispatch thread fall behind the OS
            # event stream during a large burst. The index behind this
            # lookup can never be stale — see inventory.py / indexed_store.py.
            for item_type in ("files", "folders"):
                if find_uuid_by_name(self.project, item_type, parent_uuid, path.name):
                    log.debug(f"[Watcher] {path.name} already tracked under "
                              f"parent={parent_uuid} — skipping to avoid re-upload loop")
                    return  # Already tracked — skip to avoid re-upload loop

            # [v25.7E] Proof-based readiness gate (Section 2.2 of the
            # Concurrency Fix Developer Guide) — inserted here, after the
            # duplicate-tracking checks above and before the in-flight mark
            # below, per the guide's Implementation Map. Only files (never
            # directories, which have no chunk-read race to gate) go
            # through it. Bounded and best-effort — see readiness.py.
            if not path.is_dir():
                gate_before_dispatch(path)

            # FIX 10: mark BEFORE doing anything else — synchronous, so the
            # very next event for this path (even microseconds later) sees it.
            _mark_sender_uploading(path_key)
            log.debug(f"[Watcher] Marked in-flight and dispatching sync for {path.name} "
                      f"(is_dir={path.is_dir()}, parent={parent_uuid})")

            if path.is_dir():
                try:
                    sync_create_folder(self.project, path.name, parent_uuid)
                finally:
                    # sync_create_folder is fully synchronous — safe to
                    # clear the mark as soon as it returns.
                    _unmark_sender_uploading(path_key)
            else:
                # sync_create_file clears the mark itself: immediately for
                # the single-server branch, or once the background upload
                # thread finishes for the multi-server branch.
                sync_create_file(self.project, path, parent_uuid, path_key=path_key)
        except Exception as e:
            _unmark_sender_uploading(path_key)
            log.error(f"[Watcher:Sync] {e}", exc_info=True)

    def _handle_delete(self, path: Path):
        try:
            name        = path.name
            # SURGERY: same O(1) lookup, keyed on the same parent_uuid
            # _trigger_sync already computes — this removes the old
            # name-only linear scan without adding any new capability.
            parent_uuid = self._get_parent_uuid(path)
            for item_type in ("files", "folders"):
                uid = find_uuid_by_name(self.project, item_type, parent_uuid, name)
                if uid:
                    log.debug(f"[Watcher] Matched deleted path {name} -> uuid={uid}, "
                              f"dispatching sync_delete")
                    sync_delete(self.project, uid)
                    return
            log.debug(f"[Watcher] Deleted path {name} had no matching inventory entry — ignoring")
        except Exception as e:
            log.error(f"[Watcher:Delete] {e}", exc_info=True)

    def _is_hidden(self, path: Path) -> bool:
        name = path.name
        return (
            ".inventory_cache" in name
            or ".checkpoint" in name
            # [v25.7E] Receiver-side staging files (Section 2.1) are never
            # meant to be synced under their staging name — they exist only
            # until the atomic os.replace() reveals the real filename. This
            # is belt-and-suspenders on top of _is_receiver_path() below
            # (which already marks the staging path for the duration of the
            # download): a staging leftover from a crashed prior run, seen
            # before any mark exists, must still never be picked up as a
            # brand-new local file to upload.
            or name.endswith(STAGING_FILE_SUFFIX)
            or ".mpsas_quarantine" in path.parts
        )

    def _get_parent_uuid(self, path: Path) -> str:
        parent = path.parent
        if parent == self.proj_dir:
            return "root"
        try:
            rel_parts    = parent.relative_to(self.proj_dir).parts
            current_parent = "root"
            for part in rel_parts:
                current_parent = _get_or_create_folder_uuid(
                    self.project, part, current_parent
                )
            return current_parent
        except ValueError:
            return "root"


def start_project_watcher(project: str, stop_event: threading.Event):
    with _watchers_lock:
        if project in _watchers:
            log.debug(f"[Watcher] start_project_watcher: '{project}' already running — no-op")
            return
        watcher = _ProjectWatcher(project, stop_event)
        t = threading.Thread(
            target=watcher.run,
            daemon=True,
            name=f"Watcher-{project}",
        )
        t.start()
        _watchers[project] = (watcher, t)
        active_count = len(_watchers)
    log.info(f"[Watcher] start_project_watcher: launched thread for '{project}' "
             f"({active_count} watcher(s) now active)")


def stop_project_watchers():
    global _watchers
    # SURGERY: snapshot-and-clear happens atomically under the lock (this is
    # the same "photograph the shelf, then work from the photograph" pattern
    # used for the inventory fix) — the actual stop_event.set() calls happen
    # OUTSIDE the lock, since they can trigger watcher-thread callbacks and we
    # never want to hold a lock while calling into other code (deadlock risk).
    with _watchers_lock:
        to_stop = list(_watchers.items())
        watcher_count = len(_watchers)
        _watchers.clear()
    log.debug(f"[Watcher] stop_project_watchers: signalling {watcher_count} watcher(s)")
    for proj, (watcher, thread) in to_stop:
        watcher.stop_event.set()
        log.debug(f"[Watcher] stop_event set for '{proj}'")
    log.info("[Watcher] All observers shutting down")

