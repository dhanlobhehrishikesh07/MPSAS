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

from .config import SERVER_DIR
from .state import (
    _is_receiver_path, _is_sender_uploading,
    _mark_sender_uploading, _unmark_sender_uploading,
)
from .inventory import _get_or_create_folder_uuid, find_uuid_by_name
from .sync_ops import sync_create_folder, sync_create_file, sync_delete

_watchers: dict = {}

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

            # ISSUE 1 FIX: O(1) name-index lookup replaces the old linear
            # scan over the whole inventory (was O(n) per event, O(n^2)
            # across a burst — the root cause of the small-file-burst test
            # only dispatching ~1,540/2,875 files, with the miss rate
            # getting progressively worse as the inventory grew during the
            # burst). See MPSAS Issue 1 Developer Guide.
            for item_type in ("files", "folders"):
                if find_uuid_by_name(self.project, item_type, parent_uuid, path.name):
                    log.debug(f"[Watcher] {path.name} already tracked under "
                              f"parent={parent_uuid} — skipping to avoid re-upload loop")
                    return  # Already tracked — skip to avoid re-upload loop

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
            parent_uuid = self._get_parent_uuid(path)
            # ISSUE 1 FIX: O(1) name-index lookup replaces the old linear
            # scan over the whole inventory. parent_uuid is computed the
            # same way _trigger_sync already does — this adds no new
            # capability, it only removes the O(n) scan.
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
    log.info(f"[Watcher] start_project_watcher: launched thread for '{project}' "
             f"({len(_watchers)} watcher(s) now active)")


def stop_project_watchers():
    global _watchers
    log.debug(f"[Watcher] stop_project_watchers: signalling {len(_watchers)} watcher(s)")
    for proj, (watcher, thread) in _watchers.items():
        watcher.stop_event.set()
        log.debug(f"[Watcher] stop_event set for '{proj}'")
    _watchers.clear()
    log.info("[Watcher] All observers shutting down")

