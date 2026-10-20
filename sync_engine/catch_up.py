"""
sync_engine.catch_up
────────────────────
Start-up catch-up (task 6C): find work the live watcher could not have seen.

The watcher reacts to OS events. A file created while the engine was off, or
whose upload was lost in a crash, never fires an event again, so nothing
re-sends it. run_catch_up() walks a project folder at start and hands every
untracked file to the watcher's OWN handler (_trigger_sync), so every normal
rule applies: hidden/staging names, receiver marks, in-flight guard, parent
lookup, the readiness gate, sync_create_folder / sync_create_file.

Which files count (engine_settings "catch_up_scan"):
    since_last_run (default)  files changed since the previous run's scan
                              watermark (run_state). Files that were there before
                              the engine ever ran are left alone, as today.
    all                       every untracked file.
    off                       no scan.

After a crash (recovery=True) the local inventory can be behind reality: it is
flushed on a timer and replay never re-applies this device's own entries. A
file that WAS uploaded could look untracked, and sending it again would put a
duplicate on every other device. So in recovery mode the remote inventory is
read first and every remote entry whose local counterpart exists (same place,
same size) is adopted into the local inventory. If the remote inventory cannot
be read, nothing is sent and the scan is reported incomplete.

Staging leftovers (*.mpsas-part): removed when the final file already exists or
nothing knows the file; kept when the inventory knows it (the pending resume or
reconciliation re-fetches it and reuses the shell). A staging file that is
marked as in use right now is never touched.
"""
import os
import time
from pathlib import Path

import debug_logger as log

from .config import SERVER_DIR, STAGING_FILE_SUFFIX
from .state import _is_receiver_path
from .firebase_client import _fb_get
from .inventory import (inventory_path, get_local_inventory, save_local_inventory,
                        find_uuid_by_name, _uuid_to_local_path_from_inv)
from .watcher import _ProjectWatcher

SLACK_S = 2.0           # tolerance on the watermark comparison


def _stamp(path: Path) -> float:
    st = path.stat()
    return max(st.st_mtime, st.st_ctime)


def adopt_remote(project: str, remote_inv: dict) -> dict:
    """Recovery: add to the local inventory every remote folder and file whose
    local counterpart exists (folder: a directory; file: a file of the same
    size) and that the local inventory does not know under that name and
    parent. Parents first. Returns counts."""
    remote_folders = remote_inv.get("folders") or {}
    remote_files = remote_inv.get("files") or {}
    if not isinstance(remote_folders, dict):
        remote_folders = {}
    if not isinstance(remote_files, dict):
        remote_files = {}
    view = {"folders": remote_folders, "files": remote_files}
    inv = get_local_inventory(project)
    adopted = {"folders": 0, "files": 0}

    todo = []
    for uid, meta in remote_folders.items():
        if not isinstance(meta, dict) or uid in inv.get("folders", {}):
            continue
        if find_uuid_by_name(project, "folders", meta.get("parent_id", "root"), meta.get("name", "")):
            continue
        p = _uuid_to_local_path_from_inv(project, uid, view)
        if p is not None and p.is_dir():
            todo.append((len(p.parts), uid, meta))
    for _, uid, meta in sorted(todo, key=lambda x: (x[0], x[1])):
        inv.setdefault("folders", {})[uid] = dict(meta)
        adopted["folders"] += 1

    for uid, meta in remote_files.items():
        if not isinstance(meta, dict) or uid in inv.get("files", {}):
            continue
        if find_uuid_by_name(project, "files", meta.get("parent_id", "root"), meta.get("name", "")):
            continue
        p = _uuid_to_local_path_from_inv(project, uid, view)
        if p is None or not p.is_file():
            continue
        try:
            same = p.stat().st_size == int(meta.get("size_bytes", -1))
        except Exception:
            same = False
        if same:
            inv.setdefault("files", {})[uid] = dict(meta)
            adopted["files"] += 1

    if adopted["folders"] or adopted["files"]:
        save_local_inventory(project, inv)
        log.info(f"[CatchUp:{project}] adopted from the remote inventory: {adopted}")
    return adopted


def _clean_staging(project: str, watcher, path: Path, summary: dict) -> None:
    if _is_receiver_path(path):
        return                                    # a download is using it right now
    final = path.with_name(path.name[:-len(STAGING_FILE_SUFFIX)])
    try:
        if final.exists():
            path.unlink()
            summary["staging_removed"] += 1
            log.info(f"[CatchUp:{project}] removed stale staging file {path.name} (final file exists)")
            return
        parent_uuid = _lookup_parent_uuid(project, watcher, final)
        if parent_uuid and find_uuid_by_name(project, "files", parent_uuid, final.name):
            summary["staging_kept"] += 1          # the inventory knows it: it will be re-fetched
            return
        path.unlink()
        summary["staging_removed"] += 1
        log.info(f"[CatchUp:{project}] removed orphan staging file {path.name} (nothing knows the file)")
    except Exception as e:
        summary["errors"] += 1
        log.warning(f"[CatchUp:{project}] staging cleanup of {path.name} failed: {e}")


def _lookup_parent_uuid(project: str, watcher, path: Path):
    """The tracked uuid of path's parent folder, or None. Unlike the watcher's
    _get_parent_uuid this NEVER creates anything: that helper makes a missing
    ancestor exist in the local inventory only, which is exactly the state this
    module must not leave behind."""
    try:
        rel = path.parent.relative_to(watcher.proj_dir).parts
    except ValueError:
        return "root"
    current = "root"
    for part in rel:
        current = find_uuid_by_name(project, "folders", current, part)
        if not current:
            return None
    return current


def _ensure_ancestors(project: str, watcher, path: Path) -> bool:
    """Publish every untracked ancestor folder of `path`, top-down, so a new
    file or folder never points at a folder that exists only in the local
    inventory. MUST run before any call to the watcher's _get_parent_uuid,
    which would otherwise create the missing ancestors locally only. Returns
    False if an ancestor could not be made to exist (the caller skips the path)."""
    try:
        rel = path.parent.relative_to(watcher.proj_dir).parts
    except ValueError:
        return True
    current_parent = "root"
    cur = watcher.proj_dir
    for part in rel:
        cur = cur / part
        uid = find_uuid_by_name(project, "folders", current_parent, part)
        if not uid:
            watcher._trigger_sync(cur)
            uid = find_uuid_by_name(project, "folders", current_parent, part)
            if not uid:
                return False
        current_parent = uid
    return True


def run_catch_up(project: str, stop_event, since=None, mode: str = "since_last_run",
                 recovery: bool = False) -> dict:
    """Walk the project folder and hand untracked files and folders to the
    watcher's own handler. Returns a summary dict; summary["complete"] is
    False when the scan was cut short (stop requested, remote inventory
    unreadable in recovery mode)."""
    summary = {"complete": False, "examined": 0, "tracked": 0, "older_skipped": 0,
               "dispatched": 0, "folders_dispatched": 0, "conflicts": 0,
               "adopted": {"folders": 0, "files": 0},
               "staging_removed": 0, "staging_kept": 0, "errors": 0, "mode": mode}
    if mode not in ("since_last_run", "all", "off"):
        mode = summary["mode"] = "since_last_run"
    proj_dir = SERVER_DIR / project
    if not proj_dir.is_dir():
        summary["complete"] = True
        return summary

    watcher = _ProjectWatcher(project, stop_event)
    cutoff = None if mode == "all" else since
    scan_files = mode != "off" and (mode == "all" or since is not None)
    if mode == "since_last_run" and since is None:
        log.info(f"[CatchUp:{project}] no previous-run reference (first run or unreadable state): "
                 f"no files are scanned; staging cleanup only")

    remote_names: set = set()
    if recovery and scan_files:
        remote = _fb_get(inventory_path(project))
        if not isinstance(remote, dict):
            log.warning(f"[CatchUp:{project}] recovery: the remote inventory cannot be read, so no file "
                        f"is sent (it could be a duplicate); scan incomplete, will repeat at next start")
            scan_files = False
            summary["errors"] += 1
            summary["remote_unreadable"] = True
        else:
            summary["adopted"] = adopt_remote(project, remote)
            rf = remote.get("files") or {}
            remote_names = {(m.get("parent_id", "root"), m.get("name", ""))
                            for m in (rf.values() if isinstance(rf, dict) else []) if isinstance(m, dict)}

    t0 = time.monotonic()
    for dirpath, dirnames, filenames in os.walk(proj_dir):
        if stop_event.is_set():
            log.info(f"[CatchUp:{project}] stop requested; scan cut short")
            return summary
        cur = Path(dirpath)
        dirnames[:] = sorted(d for d in dirnames if not watcher._is_hidden(cur / d))
        for name in sorted(filenames):
            p = cur / name
            if name.endswith(STAGING_FILE_SUFFIX):
                _clean_staging(project, watcher, p, summary)
                continue
            if not scan_files or watcher._is_hidden(p) or _is_receiver_path(p):
                continue
            if stop_event.is_set():
                return summary
            summary["examined"] += 1
            try:
                if cutoff is not None and _stamp(p) < cutoff - SLACK_S:
                    summary["older_skipped"] += 1
                    continue
                if not _ensure_ancestors(project, watcher, p):
                    summary["errors"] += 1
                    log.warning(f"[CatchUp:{project}] could not publish the folders above {p.name}; skipped")
                    continue
                parent_uuid = watcher._get_parent_uuid(p)
                if find_uuid_by_name(project, "files", parent_uuid, p.name):
                    summary["tracked"] += 1
                    continue
                if (parent_uuid, p.name) in remote_names:
                    # Recovery: the remote inventory already has a file with this name in
                    # this folder that could not be adopted (different size). Sending ours
                    # would put a second same-named file on every device; leave it for a human.
                    summary["conflicts"] += 1
                    log.warning(f"[CatchUp:{project}] CONFLICT: {p.name} already exists remotely in "
                                f"this folder with different content; not sent")
                    continue
                log.info(f"[CatchUp:{project}] untracked file found, dispatching: {p.name}")
                watcher._trigger_sync(p)
                summary["dispatched"] += 1
            except FileNotFoundError:
                continue
            except Exception as e:
                summary["errors"] += 1
                log.error(f"[CatchUp:{project}] {p.name}: {e}", exc_info=True)
        if scan_files:
            for d in dirnames:                      # new empty folders created while offline
                p = cur / d
                try:
                    if cutoff is not None and _stamp(p) < cutoff - SLACK_S:
                        continue
                    if not _ensure_ancestors(project, watcher, p):
                        summary["errors"] += 1
                        continue
                    parent_uuid = watcher._get_parent_uuid(p)
                    if not find_uuid_by_name(project, "folders", parent_uuid, d):
                        watcher._trigger_sync(p)
                        summary["folders_dispatched"] += 1
                except Exception as e:
                    summary["errors"] += 1
                    log.warning(f"[CatchUp:{project}] folder {d}: {e}")
    summary["complete"] = not summary.get("remote_unreadable", False)
    log.info(f"[CatchUp:{project}] done in {time.monotonic() - t0:.2f}s: {summary}")
    return summary


def run_recovery_reconciliation(project: str):
    """After a crash, run the reconciliation pass now instead of waiting for
    its 10-minute throttle: it re-fetches anything the inventory says should
    exist and is missing or wrong on disk."""
    from . import reconciliation
    with reconciliation._reconcile_state_lock:
        reconciliation._RECONCILE_LAST_RUN.pop(project, None)
    reconciliation.run_reconciliation(project)
