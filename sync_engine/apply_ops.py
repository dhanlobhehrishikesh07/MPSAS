"""
sync_engine.apply_ops
────────────────────────
Layer L3 — Receiver-side apply handlers.

These functions turn a journal entry into an actual local filesystem change
on a receiving machine. They deliberately never call sync_ops.py's sender
functions or push new Journal entries — this one-way rule is what prevents
an infinite create→apply→re-create loop between two devices (see FIX 7 in
the original header). File integrity is checked twice: per-chunk (hash
compare after each chunk download) and once for the whole reassembled file;
a whole-file mismatch triggers automatic quarantine and up to
MAX_CORRUPTION_RETRIES retries.

ISSUE 2 FIX: _apply_create_file's secondary duplicate-guard now compares
against state.get_last_applied_gsid(file_uuid) (Surgery 2) instead of the
project-wide journal checkpoint scalar, and waits on a per-folder
"ready" event (Surgery 4b) when its parent folder isn't in local
inventory yet — the folder-before-file race introduced by sharding
Journal events per file_uuid in stream_bridge.py.
"""
import threading
import time
import shutil
import uuid
import hashlib
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

import debug_logger as log
from .config import CHUNK_SIZE, RETRY_WAIT_SECONDS
from .utils import _now_ts, _sha256, _get_system_headroom
from .state import (
    PROJECT_SYNC_LOCK, PROJECT_SYNC_STATE,
    _mark_receiver_path, _unmark_receiver_path, _adjust_velocity,
    get_or_create_ready_event, clear_ready_event,
    get_last_applied_gsid, get_or_create_folder_ready_event,
    report_chunk_result, record_file_completed,
)
from .firebase_client import get_device_name
from .drive_client import get_drive_service, drive_download_chunk
from .inventory import (
    get_local_inventory, save_local_inventory, get_inventory_item,
    uuid_to_local_path, uuid_to_local_path_from_meta,
    _uuid_to_local_path_from_inv, _collect_recursive_uuids,
)
from .transfer import mark_transfer_server_done

# ── Socket batching (download side only — mirrors the original code, which
# only ever throttled this on the receiver's download loop, never on upload).
# socket_counter/socket_lock/BATCH_LIMIT below are extracted verbatim from
# core.py, where they lived as bare module globals right before this section. ──

socket_counter = 0
socket_lock    = threading.Lock()
BATCH_LIMIT    = 200

def _apply_create_folder(project: str, folder_uuid: str, meta: dict):
    log.debug(f"[Apply:CREATE_FOLDER] project={project} uuid={folder_uuid} "
              f"name={meta.get('name')!r} parent={meta.get('parent_id')}")
    local_path = uuid_to_local_path_from_meta(project, folder_uuid, meta)
    if local_path:
        try:
            # FIX 3: mark path as receiver-written before creating on disk
            _mark_receiver_path(local_path)
            local_path.mkdir(parents=True, exist_ok=True)
            log.info(f"[Apply:CREATE_FOLDER] {local_path}")
        except Exception as e:
            log.error(f"[Apply:CREATE_FOLDER] {e}")
        finally:
            # Unmark after a brief delay so watcher event is already processed
            threading.Timer(2.0, _unmark_receiver_path, args=(local_path,)).start()

    inv = get_local_inventory(project)
    inv.setdefault("folders", {})[folder_uuid] = {
        "name":        meta.get("name", folder_uuid),
        "parent_id":   meta.get("parent_id", "root"),
        "created_at":  _now_ts(),
        "modified_at": _now_ts(),
    }
    save_local_inventory(project, inv)


# FIX 12 support: prevents two applies (normal journal replay, a
# corruption-triggered retry, and a reconciliation pass) from ever running
# concurrently for the same file_uuid, which would mean two threads writing
# chunks into the same local file at once.
_APPLYING_UUIDS: set[str] = set()
_APPLYING_UUIDS_LOCK = threading.Lock()

def _try_start_apply(file_uuid: str) -> bool:
    with _APPLYING_UUIDS_LOCK:
        if file_uuid in _APPLYING_UUIDS:
            log.debug(f"[Apply:Guard] {file_uuid} already in-flight — guard denied")
            return False
        _APPLYING_UUIDS.add(file_uuid)
        log.debug(f"[Apply:Guard] {file_uuid} guard acquired "
                  f"({len(_APPLYING_UUIDS)} apply(ies) in flight)")
        return True

def _finish_apply(file_uuid: str):
    with _APPLYING_UUIDS_LOCK:
        _APPLYING_UUIDS.discard(file_uuid)
        log.debug(f"[Apply:Guard] {file_uuid} guard released "
                  f"({len(_APPLYING_UUIDS)} apply(ies) remaining)")


def _apply_create_file(project: str, file_uuid: str, meta: dict, gsid: str):
    """Receiver-side file creation entry point: build ghost shell then
    download chunks.
    FIX 1/3: Register the local path in _RECEIVER_WRITTEN before writing any
    bytes so the watcher skips it and does NOT re-upload back to Drive.
    FIX 12: Guarded by _try_start_apply so a corruption retry or a
    reconciliation pass can never overlap with an apply already in flight
    for this same file_uuid. This function OWNS acquiring the guard; the
    actual work is in _apply_create_file_body so that a corruption retry
    (which is logically a continuation of the same apply, still holding
    the guard) can call the body directly without trying to re-acquire a
    guard it already holds.
    """
    log.debug(f"[Apply:CREATE] project={project} uuid={file_uuid} gsid={gsid} "
              f"name={meta.get('name')!r}")
    current_inv  = get_local_inventory(project)

    # ISSUE 2 FIX — Surgery 2: this secondary create-file guard ran the
    # same flawed global-scalar comparison the live stream path had
    # (checkpoint is project-wide, not per-file). Switched to the same
    # per-uuid gate as Surgery 1/2 elsewhere — a file's fate depends only
    # on its own gsid history, never on how far an unrelated file's entry
    # happened to push the project-wide checkpoint forward.
    existing_meta = current_inv.get("files", {}).get(file_uuid)
    if existing_meta and gsid <= get_last_applied_gsid(file_uuid):
        log.debug(f"[Journal:Duplicate] Older/duplicate GSID for {file_uuid}. Ignoring.")
        return

    # ISSUE 2 FIX — Surgery 4b: sharding Journal events by file_uuid (see
    # stream_bridge.py) means this file's CREATE and its parent folder's
    # CREATE_FOLDER can land on different shards and run concurrently.
    # Only wait when the parent genuinely isn't in local inventory yet —
    # an unconditional wait would slow down the overwhelmingly common case
    # where the folder already exists.
    parent_uuid = meta.get("parent_id", "root")
    if parent_uuid and parent_uuid != "root" and parent_uuid not in current_inv.get("folders", {}):
        log.debug(f"[Apply:CREATE] Parent folder {parent_uuid} not yet local for {file_uuid} "
                  f"— waiting up to {RETRY_WAIT_SECONDS}s on its folder-ready event "
                  f"(Issue 2, Surgery 4b) ...")
        became_ready = get_or_create_folder_ready_event(parent_uuid).wait(timeout=RETRY_WAIT_SECONDS)
        if became_ready:
            current_inv = get_local_inventory(project)  # re-fetch — folder worker just wrote it
            log.debug(f"[Apply:CREATE] Parent folder {parent_uuid} became ready for {file_uuid}")
        else:
            log.warning(f"[Apply:CREATE] Timed out waiting for parent folder {parent_uuid} "
                        f"({file_uuid}) — proceeding anyway; path resolution below may fail and "
                        f"will be caught by a future reconciliation pass rather than left silent.")

    if not _try_start_apply(file_uuid):
        log.debug(f"[Apply:Skip] {file_uuid} is already being applied — "
                  f"skipping duplicate/overlapping apply.")
        return

    started = _apply_create_file_body(project, file_uuid, meta, gsid, current_inv)
    if not started:
        # Body returned early (no local_path / ghost-shell write failed) —
        # no download thread was started, so nobody else will ever release
        # this guard. Release it here.
        _finish_apply(file_uuid)


def _apply_create_file_body(project: str, file_uuid: str, meta: dict, gsid: str,
                             current_inv: dict | None = None) -> bool:
    """Does the actual ghost-shell + download-thread-launch work.
    Returns True if a background download thread was started (that thread's
    own `finally` is then responsible for releasing the _APPLYING_UUIDS
    guard for file_uuid), or False if it returned early (caller must release
    the guard itself). The caller is assumed to already hold the guard.
    """
    if current_inv is None:
        current_inv = get_local_inventory(project)

    file_meta = {
        "name":          meta.get("name", file_uuid),
        "extension":     Path(meta.get("name", "")).suffix,
        "size_bytes":    meta.get("size_bytes", 0),
        "parent_id":     meta.get("parent_id", "root"),
        "checksum":      meta.get("checksum", ""),
        "created_at":    _now_ts(),
        "last_modified": _now_ts(),
        "total_chunks":  meta.get("total_chunks", 1),
    }

    # Silent inventory update
    current_inv.setdefault("files", {})[file_uuid] = file_meta
    save_local_inventory(project, current_inv)

    local_path = _uuid_to_local_path_from_inv(project, file_uuid, current_inv)
    if not local_path:
        log.warning(f"[Apply:Ghost] Could not resolve local path for uuid={file_uuid} "
                    f"— parent folder likely missing from inventory. Aborting.")
        return False

    # FIX 1/3: Register path BEFORE touching disk so watcher events are suppressed
    _mark_receiver_path(local_path)

    try:
        local_path.parent.mkdir(parents=True, exist_ok=True)
        if not local_path.exists():
            with open(local_path, "wb") as f:
                if file_meta["size_bytes"] > 0:
                    f.seek(file_meta["size_bytes"] - 1)
                    f.write(b"\0")
            log.debug(f"[Apply:Ghost] Pre-allocated {file_meta['size_bytes']}B shell at "
                      f"{local_path}")
    except Exception as e:
        log.error(f"[Apply:Ghost] Shell failed: {e}", exc_info=True)
        _unmark_receiver_path(local_path)
        return False

    # ISSUE 1 FIX — Surgery 1: create the ready-event now, BEFORE the download
    # thread starts, so there is never a window where the thread could ask
    # for an event that doesn't exist yet. get_or_create_ready_event() is
    # idempotent — the worker in stream_bridge.py will just find and .set()
    # this same Event object later once the Transfer entry actually merges.
    get_or_create_ready_event(file_uuid)

    log.info(f"[Apply:CREATE] Starting background download thread for {local_path.name} "
             f"({file_meta['total_chunks']} chunk(s), uuid={file_uuid})")
    threading.Thread(
        target=_download_file_chunks,
        args=(project, file_uuid, local_path,
              file_meta["total_chunks"], file_meta["checksum"], gsid, meta),
        daemon=True,
        name=f"Download-{file_uuid[:8]}",
    ).start()
    return True


# FIX 11: Silent-corruption quarantine + bounded auto-retry.
# Root cause of the "landed but wrong bytes" accuracy hole: when the final
# whole-file hash didn't match, the code logged an error and stopped — the
# wrong-content file was left in place under its real name, indistinguishable
# from a correct one to anything that isn't re-hashing it. That's the worst
# kind of failure because it's invisible: the sync log shows nothing wrong.
MAX_CORRUPTION_RETRIES = 3
_corruption_retry_counts: dict[str, int] = {}
_corruption_retry_lock = threading.Lock()

def _quarantine_and_retry_corrupted_file(project: str, file_uuid: str,
                                          local_path: Path, gsid: str,
                                          origin_meta: dict) -> bool:
    """
    Called when a fully-downloaded file fails its final whole-file hash
    check. Moves the wrong-content bytes out of the live path (so nothing
    downstream ever reads them believing they're correct), clears the local
    inventory entry for this uuid (so it reads as "missing" rather than
    "silently wrong" if anything inspects state before the retry lands),
    and re-runs the apply pipeline from scratch — up to
    MAX_CORRUPTION_RETRIES times — before giving up and leaving the gap for
    the reconciliation pass (FIX 12) to catch on its next cycle.

    IMPORTANT: this is called from inside the failing download's own thread,
    which already holds the _APPLYING_UUIDS guard for file_uuid. It calls
    _apply_create_file_body directly (not the public _apply_create_file
    wrapper) so it reuses that same guard ownership instead of trying to
    re-acquire a guard it's already holding — which would just deadlock the
    retry (it would always see "already applying" and skip).

    Returns True if a new download thread was started (guard ownership
    transfers to it — the caller must NOT release the guard itself), or
    False if no retry was started (caller must release the guard).
    """
    try:
        quarantine_dir = local_path.parent / ".mpsas_quarantine"
        quarantine_dir.mkdir(parents=True, exist_ok=True)
        dest = quarantine_dir / f"{file_uuid}_{int(time.time())}_{local_path.name}"
        if local_path.exists():
            shutil.move(str(local_path), str(dest))
        log.warning(f"[Download:Quarantine] Corrupted '{local_path.name}' "
                    f"moved to {dest} (not left under its real name).")
    except Exception as e:
        log.error(f"[Download:Quarantine] Failed to quarantine {local_path}: {e}")

    try:
        inv = get_local_inventory(project)
        inv.get("files", {}).pop(file_uuid, None)
        save_local_inventory(project, inv)
    except Exception as e:
        log.error(f"[Download:Quarantine] Inventory cleanup failed for {file_uuid}: {e}")

    with _corruption_retry_lock:
        attempts = _corruption_retry_counts.get(file_uuid, 0) + 1
        _corruption_retry_counts[file_uuid] = attempts

    if attempts <= MAX_CORRUPTION_RETRIES:
        log.warning(f"[Download:Retry] Re-attempting '{local_path.name}' "
                    f"(corruption retry {attempts}/{MAX_CORRUPTION_RETRIES})")
        try:
            return _apply_create_file_body(project, file_uuid, origin_meta, gsid)
        except Exception as e:
            log.error(f"[Download:Retry] Re-apply failed for {file_uuid}: {e}")
            return False
    else:
        log.error(f"[Download:GaveUp] '{local_path.name}' failed hash verification "
                  f"{MAX_CORRUPTION_RETRIES} times in a row. Leaving for the next "
                  f"reconciliation pass rather than retrying forever.")
        return False


def _download_file_chunks(project: str, file_uuid: str, local_path: Path,
                            total_chunks: int, expected_hash: str, gsid: str,
                            origin_meta: dict | None = None):
    """Pipelined Parallel Downloader.
    FIX 1/3: Unmarks the receiver path on completion so watcher can resume
    tracking the file (e.g. for future local edits that should be synced).
    FIX 11: origin_meta (the raw journal meta) is threaded through so that a
    final hash-mismatch can trigger a clean, bounded re-apply instead of
    silently leaving corrupted bytes on disk under the real filename.
    """
    if origin_meta is None:
        origin_meta = {}
    global socket_counter
    downloaded_count  = 0
    processed_indices: set[int] = set()
    start_time        = time.time()
    MAX_DOWNLOAD_WAIT = 20 * 60  # 20 minutes
    # FIX 12: tracks whether a corruption-triggered retry started a new
    # download thread that has taken over ownership of the _APPLYING_UUIDS
    # guard for this file_uuid — if so, THIS call's finally must not release it.
    retry_started = False

    log.debug(f"[Download] Starting pipelined download for {local_path.name} "
              f"({total_chunks} chunk(s), expected_hash={expected_hash[:12]}...)")

    try:
        while downloaded_count < total_chunks:
            if time.time() - start_time > MAX_DOWNLOAD_WAIT:
                log.warning(f"[Download:Timeout] {local_path.name} gave up after 20 min "
                            f"({downloaded_count}/{total_chunks} chunks).")
                return

            ready_to_download = []
            have_entry        = False

            with PROJECT_SYNC_LOCK:
                transfer_root = PROJECT_SYNC_STATE.get(project, {}).get("transfer", {})
                have_entry    = file_uuid in transfer_root

                if have_entry:
                    entry     = transfer_root.get(file_uuid, {})
                    chunk_map = entry.get("chunks", {})

                    if isinstance(chunk_map, list):
                        chunk_map = {str(i): v for i, v in enumerate(chunk_map) if v is not None}

                    for idx_str, info in list(chunk_map.items()):
                        idx = int(idx_str)
                        if idx not in processed_indices and info.get("status") == "READY":
                            ready_to_download.append((idx, info.get("gdrive_id"), info.get("hash")))

            # ISSUE 1 FIX — Surgery 1: the entry not being here YET is not
            # proof it's never coming — it may just mean the single (or now
            # sharded) merge worker hasn't caught up under a burst. Instead
            # of guessing from one dict-membership check, wait on the
            # per-file_uuid ready-event that stream_bridge.py's worker sets
            # the instant it finishes merging this entry. The wait is
            # bounded (RETRY_WAIT_SECONDS) so a genuinely-missing entry
            # (e.g. the file really was deleted mid-transfer) still produces
            # a real, logged abort instead of hanging forever — it just no
            # longer aborts on lucky-but-wrong timing.
            # NOTE: this must happen OUTSIDE the PROJECT_SYNC_LOCK block
            # above — the merge worker needs that same lock to write the
            # entry we're waiting for, so waiting while holding it would
            # deadlock the very thing we're waiting on.
            if not have_entry:
                if downloaded_count >= total_chunks:
                    break
                ready_event = get_or_create_ready_event(file_uuid)
                if not ready_event.wait(timeout=RETRY_WAIT_SECONDS):
                    log.warning(f"[Download:Abort] {file_uuid} entry never arrived after "
                                f"{RETRY_WAIT_SECONDS}s wait ({downloaded_count}/{total_chunks} "
                                f"chunks) — giving up.")
                    return
                log.debug(f"[Download] {file_uuid} entry became ready — resuming chunk scan")
                continue

            if ready_to_download:
                log.debug(f"[Download] {len(ready_to_download)} chunk(s) ready — "
                          f"dispatching batch for {local_path.name}")

                def download_worker(idx, g_id, c_hash):
                    # [MultiGate Section 4A.2] report per-chunk latency into
                    # the "disk_io" gate's window — see throttle_monitor.py
                    # module docstring, JUDGMENT CALL 2, for why downloads
                    # (network fetch + local disk write) report here rather
                    # than "bandwidth". No-op until a monitor is running.
                    t_chunk_start = time.monotonic()
                    dl_service = get_drive_service()
                    if not dl_service:
                        log.warning(f"[Download:Chunk-{idx}] No Drive service available")
                        report_chunk_result("disk_io", False, (time.monotonic() - t_chunk_start) * 1000.0)
                        return None
                    chunk_bytes = drive_download_chunk(dl_service, g_id)
                    if chunk_bytes is None:  
                        log.warning(f"[Download:Chunk-{idx}] Empty/failed download for gdrive_id={g_id}")
                        report_chunk_result("disk_io", False, (time.monotonic() - t_chunk_start) * 1000.0)
                        return None
                    actual_c_hash = hashlib.sha256(chunk_bytes).hexdigest()
                    if actual_c_hash != c_hash:
                        log.warning(f"[Download:Corrupt] Chunk {idx} hash mismatch — will retry.")
                        report_chunk_result("disk_io", False, (time.monotonic() - t_chunk_start) * 1000.0)
                        return None
                    try:
                        with open(local_path, "r+b") as f:
                            f.seek(idx * CHUNK_SIZE)
                            f.write(chunk_bytes)
                        latency_ms = (time.monotonic() - t_chunk_start) * 1000.0
                        report_chunk_result("disk_io", True, latency_ms)
                        log.debug(f"[Download:Chunk-{idx}] Written OK ({len(chunk_bytes)}B)")
                        return idx
                    except Exception as e:
                        report_chunk_result("disk_io", False, (time.monotonic() - t_chunk_start) * 1000.0)
                        log.error(f"[Download:WriteError] Chunk {idx}: {e}", exc_info=True)
                        return None

                with ThreadPoolExecutor(max_workers=5) as executor:
                    futures = [executor.submit(download_worker, i, g, h)
                               for i, g, h in ready_to_download]
                    for future in as_completed(futures):
                        res = future.result()
                        if res is not None:
                            processed_indices.add(res)
                            downloaded_count += 1

            if downloaded_count < total_chunks:
                headroom      = _get_system_headroom()
                poll_interval = 0.2 if headroom > 0.5 else 0.5
                time.sleep(poll_interval)

        # Final Verification
        if downloaded_count == total_chunks:
            actual_hash = _sha256(local_path)
            if actual_hash == expected_hash:
                log.info(f"[Download:Success] {local_path.name}")
                mark_transfer_server_done(project, file_uuid, get_device_name())
                _adjust_velocity(True)
                # [MultiGate Section 4A.3] feed the rolling throughput-floor
                # tracker — inert cost until a monitor thread reads it.
                try:
                    byte_count = local_path.stat().st_size
                except OSError:
                    byte_count = 0
                record_file_completed(chunk_count=total_chunks, byte_count=byte_count)
                with _corruption_retry_lock:
                    _corruption_retry_counts.pop(file_uuid, None)
            else:
                log.error(f"[Download:FAIL] Final hash mismatch for {local_path.name}! "
                          f"expected={expected_hash[:12]} got={actual_hash[:12]}")
                _adjust_velocity(False)
                # FIX 11: don't leave wrong bytes silently in place — quarantine
                # and auto-retry instead of just logging and stopping.
                retry_started = _quarantine_and_retry_corrupted_file(
                    project, file_uuid, local_path, gsid, origin_meta
                )

            with socket_lock:
                socket_counter += 1
                if socket_counter >= BATCH_LIMIT:
                    time.sleep(0.1)
                    socket_counter = 0

    finally:
        # FIX 1/3: Always unmark so future local edits to this file are tracked
        # Use a small delay so the final write event is already consumed by watchdog
        threading.Timer(3.0, _unmark_receiver_path, args=(local_path,)).start()
        # FIX 12: only release the apply-in-progress guard if a retry didn't
        # just take over ownership of it for a new download thread.
        if not retry_started:
            _finish_apply(file_uuid)
            # ISSUE 1 FIX — Surgery 1: drop this file_uuid's ready-event once
            # this attempt is truly done (success or final abort) so the
            # registry doesn't grow unbounded across a long session. If a
            # retry just started, it owns a fresh attempt for the same
            # file_uuid and will clear the event itself when IT finishes —
            # clearing it here too would risk racing a brand-new waiter that
            # the retry's own thread just started waiting on.
            clear_ready_event(file_uuid)


def _apply_move(project: str, item_uuid: str, meta: dict):
    """
    FIX 7: Apply MOVE locally without calling sync_move.
    sync_move is the sender-side function — it also pushes to Firebase,
    which would cause duplicate journal entries when called from the receiver.
    Instead, update inventory in RAM directly and do the local os.rename.
    """
    log.debug(f"[Apply:MOVE] project={project} item={item_uuid} -> "
              f"{meta.get('new_parent_uuid')}")
    old_path = uuid_to_local_path(project, item_uuid)

    # Update inventory locally (no Firebase push)
    inv       = get_local_inventory(project)
    item_type = "files" if item_uuid in inv.get("files", {}) else "folders"
    if item_uuid in inv.get(item_type, {}):
        inv[item_type][item_uuid]["parent_id"] = meta.get("new_parent_uuid", "root")
        save_local_inventory(project, inv)
    else:
        log.warning(f"[Apply:MOVE] {item_uuid} not found in local inventory — "
                    f"filesystem move (if any) will proceed but bookkeeping was skipped")

    new_path = uuid_to_local_path(project, item_uuid)

    if old_path and new_path and old_path.exists() and old_path != new_path:
        try:
            # FIX 3: Mark both paths so watcher doesn't re-process the rename
            _mark_receiver_path(old_path)
            _mark_receiver_path(new_path)
            new_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(old_path), str(new_path))
            log.info(f"[Apply:MOVE] {old_path} → {new_path}")
        except Exception as e:
            log.error(f"[Apply:MOVE] {e}", exc_info=True)
        finally:
            threading.Timer(2.0, _unmark_receiver_path, args=(old_path,)).start()
            threading.Timer(2.0, _unmark_receiver_path, args=(new_path,)).start()
    else:
        log.debug(f"[Apply:MOVE] No local filesystem move performed for {item_uuid} "
                  f"(old_path exists={bool(old_path and old_path.exists())}, "
                  f"unchanged={old_path == new_path if old_path and new_path else 'n/a'})")


def _apply_copy(project: str, item_uuid: str, meta: dict):
    log.debug(f"[Apply:COPY] project={project} item={item_uuid} -> new_uuid={meta.get('new_uuid')}")
    src_path  = uuid_to_local_path(project, item_uuid)
    new_uuid  = meta.get("new_uuid", str(uuid.uuid4()))
    new_parent = meta.get("new_parent_uuid", "root")

    item = get_inventory_item(project, item_uuid)
    if item:
        new_meta = dict(item)
        new_meta["parent_id"]  = new_parent
        new_meta["created_at"] = _now_ts()
        # Silent inventory update — no Firebase push from receiver
        inv = get_local_inventory(project)
        inv.setdefault("files", {})[new_uuid] = new_meta
        save_local_inventory(project, inv)

    new_path = uuid_to_local_path(project, new_uuid)
    if src_path and new_path and src_path.exists():
        try:
            _mark_receiver_path(new_path)
            new_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(str(src_path), str(new_path))
            log.info(f"[Apply:COPY] {src_path} → {new_path}")
        except Exception as e:
            log.error(f"[Apply:COPY] {e}", exc_info=True)
        finally:
            threading.Timer(2.0, _unmark_receiver_path, args=(new_path,)).start()
    else:
        log.debug(f"[Apply:COPY] No local filesystem copy performed for {item_uuid} "
                  f"(src exists={bool(src_path and src_path.exists())})")


def _apply_delete(project: str, item_uuid: str, meta: dict):
    log.debug(f"[Apply:DELETE] project={project} item={item_uuid} "
              f"recursive={meta.get('recursive', False)}")
    local_path   = uuid_to_local_path(project, item_uuid)
    is_recursive = meta.get("recursive", False)

    if local_path and local_path.exists():
        try:
            _mark_receiver_path(local_path)
            if is_recursive or local_path.is_dir():
                shutil.rmtree(str(local_path), ignore_errors=True)
            else:
                local_path.unlink(missing_ok=True)
            log.info(f"[Apply:DELETE] {local_path}")
        except Exception as e:
            log.error(f"[Apply:DELETE] {e}", exc_info=True)
        # No unmark needed — path is gone
    else:
        log.debug(f"[Apply:DELETE] Local path for {item_uuid} not found on disk — "
                  f"only inventory will be cleaned up")

    if is_recursive:
        all_uuids = _collect_recursive_uuids(project, item_uuid)
        log.debug(f"[Apply:DELETE] Pruning {len(all_uuids)} inventory entries "
                  f"under folder {item_uuid}")
        inv = get_local_inventory(project)
        for uid in all_uuids:
            for t in ("files", "folders"):
                inv.get(t, {}).pop(uid, None)
        save_local_inventory(project, inv)
    else:
        inv = get_local_inventory(project)
        for t in ("files", "folders"):
            inv.get(t, {}).pop(item_uuid, None)
        save_local_inventory(project, inv)

