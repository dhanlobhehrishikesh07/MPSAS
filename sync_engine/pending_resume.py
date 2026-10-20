"""
sync_engine.pending_resume
──────────────────────────
Resume the work the pending desk loaded at start (task 6B). Runs on its own
background thread after intake is open, so a slow Firebase never delays the
engine and new work flows at the same time.

Each entry is CHECKED first, then re-submitted through exactly the path the
normal engine uses, so every normal gate and guard applies:

  upload    the file must still exist and must not already be tracked under
            its parent (the watcher's own duplicate test); then the watcher's
            sequence: readiness gate, in-flight mark, sync_create_file.
  download  the remote inventory must still list the file (deleted remotely:
            dropped) and the local copy must not already match its checksum;
            then _apply_create_file with a fresh gsid, as reconciliation does.

An entry that is no longer needed is removed from the desk. An entry that
cannot be judged now (Firebase unreachable, file already in flight) stays and
is kept for the next stop. Repeating is harmless by construction.
"""
import threading
import time
from pathlib import Path

import debug_logger as log

from .pending import DESK
from .state import (LIVE_STATE, _mark_sender_uploading, _unmark_sender_uploading,
                    _is_sender_uploading)
from .firebase_client import _fb_get
from .inventory import (inventory_path, get_local_inventory, _uuid_to_local_path_from_inv,
                        find_uuid_by_name)
from .utils import _sha256
from .journal import _next_gsid
from .apply_ops import _apply_create_file, _APPLYING_UUIDS
from .sync_ops import sync_create_file
from .readiness import gate_before_dispatch


def _resume_upload(desk, e) -> str:
    path = Path(e["path"])
    project = e["project"]
    parent_uuid = e.get("parent_uuid") or "root"
    path_key = e.get("path_key") or str(path).lower()
    if not path.is_file():
        log.info(f"[Pending:Resume] {path.name}: file is gone, dropping the entry")
        desk.done(e["id"])
        return "already_done"
    if find_uuid_by_name(project, "files", parent_uuid, path.name):
        log.info(f"[Pending:Resume] {path.name}: already tracked, dropping the entry")
        desk.done(e["id"])
        return "already_done"
    if _is_sender_uploading(path_key):
        return "deferred"
    try:
        gate_before_dispatch(path)
    except Exception as ex:
        log.warning(f"[Pending:Resume] readiness gate for {path.name} raised: {ex}")
    _mark_sender_uploading(path_key)
    try:
        result = sync_create_file(project, path, parent_uuid, path_key=path_key)
    except Exception:
        _unmark_sender_uploading(path_key)
        raise
    if not result:
        return "deferred"
    log.info(f"[Pending:Resume] {path.name}: upload re-submitted")
    return "resubmitted"


def _resume_download(desk, e, cache) -> str:
    project, file_uuid = e["project"], e["file_uuid"]
    if file_uuid in _APPLYING_UUIDS:
        return "deferred"
    if project not in cache:
        inv = _fb_get(inventory_path(project))
        cache[project] = inv if isinstance(inv, dict) else None
    remote_inv = cache[project]
    if remote_inv is None:
        log.warning(f"[Pending:Resume] {e.get('name', file_uuid)}: remote inventory not reachable, kept for later")
        return "deferred"
    files = remote_inv.get("files", {})
    remote_meta = files.get(file_uuid) if isinstance(files, dict) else None
    if not isinstance(remote_meta, dict):
        log.info(f"[Pending:Resume] {e.get('name', file_uuid)}: no longer in the remote inventory, dropping the entry")
        desk.done(e["id"])
        return "already_done"
    local_path = _uuid_to_local_path_from_inv(project, file_uuid, get_local_inventory(project))
    expected = remote_meta.get("checksum", "")
    if local_path and local_path.exists() and expected:
        try:
            if _sha256(local_path) == expected:
                log.info(f"[Pending:Resume] {local_path.name}: already complete, dropping the entry")
                desk.done(e["id"])
                return "already_done"
        except Exception:
            pass
    _apply_create_file(project, file_uuid, remote_meta, _next_gsid(project))
    log.info(f"[Pending:Resume] {remote_meta.get('name', file_uuid)}: download re-submitted")
    return "resubmitted"


def resume_pending(desk=None, wait_registered_s: float = 45.0, stop_event=None,
                   poll: float = 0.25) -> dict:
    """Check and re-submit every entry on the desk. Returns a summary dict.
    Waits up to wait_registered_s for the registered-device list (an upload
    started before it is known would be treated as single-server and recorded
    in the inventory only); then goes ahead regardless."""
    desk = desk or DESK
    entries = desk.entries()
    summary = {"total": len(entries), "resubmitted": 0, "already_done": 0,
               "deferred": 0, "failed": 0}
    if not entries:
        return summary
    log.info(f"[Pending:Resume] {len(entries)} pending entr(y/ies) to check")

    def stopped():
        return stop_event is not None and stop_event.is_set()

    end = time.monotonic() + wait_registered_s
    while not LIVE_STATE.get("registered") and time.monotonic() < end and not stopped():
        time.sleep(poll)
    if not LIVE_STATE.get("registered"):
        log.warning("[Pending:Resume] no registered devices known yet; continuing as single-server")

    cache: dict = {}
    for i, e in enumerate(entries):
        if stopped():
            summary["deferred"] += len(entries) - i
            break
        try:
            if e["kind"] == "upload":
                outcome = _resume_upload(desk, e)
            else:
                outcome = _resume_download(desk, e, cache)
        except Exception as ex:
            log.error(f"[Pending:Resume] {e.get('id')}: {ex}", exc_info=True)
            outcome = "failed"
        summary[outcome] += 1
    log.info(f"[Pending:Resume] done: {summary}")
    return summary
