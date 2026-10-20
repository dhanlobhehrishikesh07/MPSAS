"""
sync_engine.sync_ops
───────────────────────
Layer L3 — Sender-side sync operations.

Everything a device does when it *originates* a change: hashing, chunked
parallel upload to Drive, and pushing atomic Inventory+Journal(+Transfer)
bundles to Firebase in one update. Deliberately never calls anything in
apply_ops.py — that one-way rule (sync_* never triggers apply_*, and
apply_* never triggers sync_*) is what prevents an infinite create→apply→
re-create loop between two devices.
"""
import uuid
import shutil
import hashlib
import threading  # [Section 1J‑2] no longer used by this module now that
                   # sync_create_file()'s threading.Thread(...).start() call
                   # (line 85, pre-1J‑2) has been replaced by
                   # SYNC_DISPATCH_POOL.submit() — kept in place rather than
                   # removed in this pass, same "flag it, don't silently
                   # clean it up outside this session's stated scope"
                   # convention state.py's own Section 1C block already
                   # uses for TRANSFER_SEMAPHORE's dead acquire/release
                   # surface. Safe, independent, low-risk cleanup for a
                   # future session.
import time
import queue
from pathlib import Path

import debug_logger as log
from . import transfer_control
from .pending import DESK
from .config import (
    CHUNK_SIZE, is_huge_payload,
    MAX_CHUNK_RETRY_ATTEMPTS, CHUNK_RETRY_BASE_DELAY_SECONDS,
    CHUNK_RETRY_MAX_DELAY_SECONDS,
)
from .utils import _now_ts, _sha256
from .state import (
    LIVE_STATE, TRANSFER_SEMAPHORE, LARGE_PAYLOAD_SEMAPHORE,
    SYNC_DISPATCH_POOL,
    _unmark_sender_uploading,
    report_chunk_result, record_file_completed,
)
from .firebase_client import _fb_ref, get_device_name
from .drive_client import get_drive_service, drive_upload_chunk
from .inventory import (
    inventory_path, get_local_inventory, save_local_inventory, add_to_inventory,
    get_inventory_item, uuid_to_local_path, _collect_recursive_uuids,
)
from .journal import _next_gsid, journal_path
from .transfer import transfer_path

def sync_create_file(project: str, local_path: Path, parent_uuid: str = "root",
                      path_key: str | None = None) -> str:
    """
    FIX 10: path_key is the in-flight upload marker registered by the watcher
    (_trigger_sync) before this function is called. If the background upload
    path is taken, ownership of clearing that mark passes to
    _upload_file_chunks (it runs in a separate thread and may take a long
    time). Every other exit from this function clears the mark itself,
    since the caller has finished the whole thing synchronously.
    """
    if path_key is None:
        path_key = str(local_path).lower()

    log.debug(f"[Sync:CREATE] Requested for project={project} path={local_path} "
              f"parent={parent_uuid} path_key={path_key}")

    if not local_path.exists() or not local_path.is_file():
        log.warning(f"[Sync:CREATE] File not found: {local_path}")
        _unmark_sender_uploading(path_key)
        return ""

    file_uuid    = str(uuid.uuid4())
    file_size    = local_path.stat().st_size
    total_chunks = max(1, (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE)
    log.debug(f"[Sync:CREATE] {local_path.name}: uuid={file_uuid} size={file_size}B "
              f"total_chunks={total_chunks}")

    meta = {
        "name":          local_path.name,
        "extension":     local_path.suffix,
        "size_bytes":    file_size,
        "parent_id":     parent_uuid,
        "total_chunks":  total_chunks,
        "created_at":    _now_ts(),
        "last_modified": _now_ts(),
    }

    # FIX 6: Use > 0 not > 1; and always record in local inventory
    if len(LIVE_STATE["registered"]) > 0:
        # FIX 10: _upload_file_chunks still owns clearing the in-flight mark
        # (in its own try/finally) once the upload actually completes.
        # SYNC_DISPATCH_POOL.submit() being fire-and-forget — same as the
        # threading.Thread(...).start() it replaces — does not change who
        # owns that; see _upload_file_chunks()'s own docstring/try-finally.
        #
        # [Section 1J‑2] Was a raw, unbounded threading.Thread(...).start()
        # per file — zero pool, zero registry entry, zero gate (the bug
        # MPSAS_Phase1_DevGuide_Section1J_Addendum.docx §1.1 documents).
        # Now routed through SYNC_DISPATCH_POOL (state.py, Subsection
        # 1J‑1) instead, the same "persistent, resizable worker pool"
        # dispatch mechanism Section 1E already gave the chunk level
        # inside _upload_file_chunks() — this closes the file-level half
        # of that same gap on the outbound side. Concurrency is now
        # bounded by SYNC_DISPATCH_POOL.current_limit (live, resized every
        # 5s by throttle_monitor.py once Subsection 1J‑3 wires that hook
        # in — until then, a fixed get_gate4_limit()-proxied ceiling, not
        # unbounded) instead of scaling 1:1 with the number of files in
        # flight. _upload_file_chunks() itself, and its own internal
        # transfer_pool.submit() call (Section 1E, chunk level), are
        # untouched — only how this file-level call gets dispatched
        # changes here.
        log.info(f"[Sync:CREATE] {len(LIVE_STATE['registered'])} device(s) registered — "
                 f"dispatching upload for {local_path.name} (uuid={file_uuid}) through "
                 f"SYNC_DISPATCH_POOL (current_limit={SYNC_DISPATCH_POOL.current_limit})")
        _pk = path_key if path_key is not None else str(local_path).lower()
        _pend_id = f"upload:{project}:{_pk}"
        # Task 6B: record the accepted work on the pending desk; it is removed
        # when the upload ends for any reason except an engine stop.
        DESK.add(_pend_id, "upload", project, path=str(local_path),
                 parent_uuid=parent_uuid, path_key=_pk, name=local_path.name)
        accepted = SYNC_DISPATCH_POOL.submit(
            _upload_file_chunks,
            project, file_uuid, local_path, total_chunks, meta, path_key,
        )
        if not accepted:
            # Task 6A: the pool is closed because the engine is stopping.
            # Nothing was recorded or uploaded yet (the inventory/journal
            # bundle is published only after the chunks), so just release
            # the in-flight mark; the file is picked up again after restart.
            log.warning(f"[Sync:CREATE] Engine is stopping: upload of {local_path.name} "
                        f"(uuid={file_uuid}) was NOT started")
            _unmark_sender_uploading(path_key)
            DESK.set_reason(_pend_id, "refused_closing")
            return ""
    else:
        log.info(f"[Sync:CREATE] No other devices registered — recording {local_path.name} "
                 f"(uuid={file_uuid}) inventory-only, no upload needed")
        try:
            meta["checksum"] = _sha256(local_path)
            add_to_inventory(project, file_uuid, "files", meta)
            log.debug(f"[Sync:CREATE] Inventory-only path complete for uuid={file_uuid}")
        finally:
            _unmark_sender_uploading(path_key)

    return file_uuid

def _read_chunk_with_backoff(local_path: Path, idx: int):
    """[v25.7E, Layer 2c] Bounded exponential-backoff retry around the
    sender's local chunk-read open() — the mirror of apply_ops.py's
    _write_chunk_with_backoff (Section 6C), reusing the SAME
    MAX_CHUNK_RETRY_ATTEMPTS / CHUNK_RETRY_BASE_DELAY_SECONDS /
    CHUNK_RETRY_MAX_DELAY_SECONDS constants (guide 2.2 bullet: "one retry
    policy for both directions, not two").

    This is the layer that turns "readiness.gate_before_dispatch() wasn't
    airtight" into "the upload still succeeds": the gate (watcher.py) is a
    best-effort, dispatch-time-only proof and is explicitly allowed to let
    a file through before the external writer has actually released its
    handle (e.g. gate ceiling hit, or a POSIX platform where the gate has
    no true proof primitive at all). This function is what actually
    absorbs that case — a sharing-violation on attempt 1 no longer aborts
    the chunk, it retries with backoff like every other transient failure.

    Returns (chunk_data, elapsed_ms) on success, or (None, elapsed_ms) once
    the retry budget is exhausted — mirroring the write-side contract of
    "report exactly one failure sample, not one per attempt."
    """
    t0 = time.monotonic()
    for attempt in range(1, MAX_CHUNK_RETRY_ATTEMPTS + 1):
        try:
            with open(local_path, "rb") as f_chunk:
                f_chunk.seek(idx * CHUNK_SIZE)
                chunk_data = f_chunk.read(CHUNK_SIZE)
            return chunk_data, (time.monotonic() - t0) * 1000.0
        except (PermissionError, OSError) as e:
            if attempt == MAX_CHUNK_RETRY_ATTEMPTS:
                log.error(f"[Upload:Chunk-{idx}] gave up after "
                          f"{MAX_CHUNK_RETRY_ATTEMPTS} attempts reading "
                          f"{local_path.name}: {e}")
                return None, (time.monotonic() - t0) * 1000.0
            delay = min(CHUNK_RETRY_MAX_DELAY_SECONDS,
                        CHUNK_RETRY_BASE_DELAY_SECONDS * (2 ** (attempt - 1)))
            log.warning(f"[Upload:Chunk-{idx}] read attempt "
                        f"{attempt}/{MAX_CHUNK_RETRY_ATTEMPTS} failed for "
                        f"{local_path.name} ({e}) — this is the sharing-"
                        f"violation-on-read race the readiness gate targets; "
                        f"retrying in {delay:.1f}s")
            time.sleep(delay)
        except Exception as e:
            # Non-sharing-violation errors (permissions unrelated to a
            # concurrent writer, disk error, etc.) are still real errors —
            # report exactly one failure and stop, same single-report
            # contract as the give-up path above.
            log.error(f"[Upload:Chunk-{idx}] non-retryable read error for "
                      f"{local_path.name}: {e}", exc_info=True)
            return None, (time.monotonic() - t0) * 1000.0
    return None, (time.monotonic() - t0) * 1000.0  # unreachable, defensive


def release_dropped_upload(project, file_uuid, local_path, total_chunks, file_meta, path_key=None):
    """Task 6A: undo what the watcher set up for an upload task that was
    removed from SYNC_DISPATCH_POOL's queue before it started (engine stop):
    clear the in-flight mark so the file is not ignored after a restart.
    Nothing was uploaded or published, so there is nothing else to undo."""
    if path_key is None:
        path_key = str(local_path).lower()
    _unmark_sender_uploading(path_key)
    DESK.set_reason(f"upload:{project}:{path_key}", "not_started")
    log.warning(f"[Upload] {Path(str(local_path)).name} (uuid={file_uuid}) never started "
                f"(engine stopping); in-flight mark released")


def _upload_file_chunks(project: str, file_uuid: str, local_path: Path,
                         total_chunks: int, file_meta: dict,
                         path_key: str | None = None):
    """
    FIX 10: path_key is the in-flight marker set by the watcher before this
    thread was started. This function now owns clearing it — via the outer
    try/finally — no matter which of the three exit paths is taken
    (full success, partial-chunk-failure abort, or Firebase push exception).
    This closes the double-fire redundant-upload window: any Created/
    Modified event that arrives for this path while the upload is still
    running is skipped by the watcher instead of starting a second upload.

    [Section 5C‑i] Pool routing: total_chunks is this file's own
    chunks-per-file "average" (n=1), passed through config.is_huge_payload()
    — the SAME classifier throttle_monitor._select_active_baseline() uses
    for the tick-level rolling average — to decide whether this transfer
    acquires TRANSFER_SEMAPHORE (small-file pool) or LARGE_PAYLOAD_SEMAPHORE
    (dedicated huge-payload pool, state.py). This is the "router" 5C‑i.2
    bullet 1 describes: the split is structural (a different semaphore
    object), not just a different baseline number applied after the fact.
    """
    if path_key is None:
        path_key = str(local_path).lower()
    _pend_id = f"upload:{project}:{path_key}"
    interrupted = False     # task 6B: True only when an engine stop ended this upload

    log.section(f"PARALLEL UPLOAD: {local_path.name}")

    try:
        chunk_payload: dict = {}
        # [5C‑i] Route to the correct pool once, up front — total_chunks
        # doesn't change over the life of this upload, so the classifier
        # only needs to run once, not per-chunk.
        transfer_pool = (LARGE_PAYLOAD_SEMAPHORE if is_huge_payload(total_chunks)
                          else TRANSFER_SEMAPHORE)
        pool_name = "LARGE_PAYLOAD_SEMAPHORE" if transfer_pool is LARGE_PAYLOAD_SEMAPHORE \
            else "TRANSFER_SEMAPHORE"

        def upload_worker(idx):
            worker_service = get_drive_service()
            if not worker_service:
                log.warning(f"[Upload:Chunk-{idx}] No Drive service available — skipping chunk.")
                return idx, None
            # [6B] Split each chunk's own timing by physical RESOURCE, not
            # by transfer direction — see throttle_monitor.py module
            # docstring, JUDGMENT CALL 2, for the bug this closes: routing
            # 100% of upload latency into "bandwidth" starved that Gate of
            # samples on a download-heavy device (CHANGES_v25.6A.md /
            # 6B.1). The local read+hash leg now reports into "disk_io"
            # and the network leg reports into "bandwidth", in BOTH
            # directions — a Gate representing a physical resource is now
            # fed by every event that actually touches that resource.
            # [v25.7E, Layer 2c] The read leg now retries with backoff
            # instead of a single bare open()+read() — this is the
            # abort-rule fix itself (guide 2.2): a chunk counts as failed
            # only after it exhausts its own retries, not after a single
            # collision with an external writer's handle. This alone is
            # what turns "0/103 instantly aborted" into "103/103 succeeded
            # after a brief retry."
            chunk_data, local_latency_ms = _read_chunk_with_backoff(local_path, idx)
            if chunk_data is None:
                if local_latency_ms > 0:
                    report_chunk_result("disk_io", False, local_latency_ms)
                return idx, None
            c_hash = hashlib.sha256(chunk_data).hexdigest()
            log.debug(f"[Upload:Chunk-{idx}] Read {len(chunk_data)}B, hash={c_hash[:12]}..., uploading")

            t_net_start = time.monotonic()
            try:
                g_id = drive_upload_chunk(worker_service, chunk_data, f"{file_uuid}_{idx}")
                net_latency_ms = (time.monotonic() - t_net_start) * 1000.0
                upload_ok = bool(g_id)
            except Exception as e:
                net_latency_ms = (time.monotonic() - t_net_start) * 1000.0
                upload_ok = False
                g_id = None
                log.error(f"[Upload:Chunk-{idx}] Exception: {e}", exc_info=True)

            # network leg -> bandwidth, both directions (6B.2)
            report_chunk_result("bandwidth", upload_ok, net_latency_ms)
            # local leg -> disk_io, both directions (6B.2)
            if local_latency_ms > 0:
                report_chunk_result("disk_io", upload_ok, local_latency_ms)

            if upload_ok:
                log.debug(f"[Upload:Chunk-{idx}] Uploaded OK -> gdrive_id={g_id}")
                return idx, {"gdrive_id": g_id, "status": "READY",
                             "hash": c_hash, "uploaded_at": _now_ts()}
            else:
                log.warning(f"[Upload] Chunk {idx} permanently failed for "
                            f"{local_path.name} — skipping chunk.")
                return idx, None

        # [Section 1E] Route chunk work into the persistent ElasticWorkerPool
        # selected above by is_huge_payload() (transfer_pool). This replaces
        # the old `with transfer_pool:` (hold one permit for the whole file)
        # wrapping a fresh, inline `ThreadPoolExecutor(max_workers=5)` (5 new
        # OS threads spawned per file, every file) with calls into
        # transfer_pool.submit() — the persistent-worker mechanism
        # worker_pool.py (Section 1B) built and state.py (Sections 1C/1D)
        # already wired TRANSFER_SEMAPHORE/LARGE_PAYLOAD_SEMAPHORE onto.
        # Concurrency is now bounded by the pool's own current_limit (live,
        # resized every 5s by throttle_monitor.py, Section 1G — a later
        # session) shared across every file currently uploading through this
        # pool, not by a fixed max_workers=5 re-created fresh per file.
        # upload_worker() itself (above) is byte-for-byte unchanged — same
        # retry-with-backoff read, same disk_io/bandwidth report_chunk_result
        # split, same return shape. Only how each chunk's call gets
        # dispatched, and how this function learns every chunk is done,
        # changes here.
        #
        # ElasticWorkerPool.submit() is fire-and-forget by design (see
        # worker_pool.py's own docstring: "never blocks the caller") — it
        # hands work to a queue, not a Future. So unlike the old
        # as_completed(futures) loop, completion is signalled back over a
        # plain queue.Queue: one _dispatch_chunk wrapper per chunk puts its
        # (idx, result) onto chunk_done when upload_worker returns, and this
        # thread (already running in its own per-file background thread —
        # see sync_create_file) blocks on chunk_done.get() exactly
        # total_chunks times. Net effect for the caller is identical to
        # before: this function does not proceed past the chunk pass until
        # every chunk has been attempted exactly once.
        chunk_done: queue.Queue = queue.Queue()

        def _dispatch_chunk(idx):
            # Task 6A: this wrapper ALWAYS reports to chunk_done, because the
            # file task below blocks until every chunk has reported. After
            # the hard stage of a drain the chunk fails fast instead of
            # starting a network call.
            if transfer_control.ABORT.is_set():
                chunk_done.put((idx, None))
                return
            try:
                res = upload_worker(idx)
            except Exception as e:
                log.error(f"[Upload] chunk {idx} of {local_path.name} raised: {e}", exc_info=True)
                res = (idx, None)
            chunk_done.put(res)
            transfer_control.note_progress()

        log.debug(f"[Upload] Routing {total_chunks} chunk worker(s) for "
                  f"{local_path.name} through {pool_name} "
                  f"(current_limit={transfer_pool.current_limit})")
        for i in range(total_chunks):
            transfer_pool.submit(_dispatch_chunk, i)
        for _ in range(total_chunks):
            idx, result = chunk_done.get()
            if result:
                chunk_payload[str(idx)] = result

        log.debug(f"[Upload] Chunk pass complete for {local_path.name}: "
                  f"{len(chunk_payload)}/{total_chunks} succeeded")

        if transfer_control.ABORT.is_set():
            # Task 6A: the engine is stopping. Nothing was published (the
            # inventory/journal bundle comes after this point), so the file
            # simply was not sent and will be sent again after restart.
            log.warning(f"[Upload:Interrupted] {local_path.name} stopped by engine stop "
                        f"({len(chunk_payload)}/{total_chunks} chunks sent); not published")
            interrupted = True
            DESK.set_reason(_pend_id, "interrupted")
            return

        # [v25.7E] This threshold is unchanged in VALUE, but its MEANING
        # changed: len(chunk_payload) now counts chunks that failed
        # after exhausting their own MAX_CHUNK_RETRY_ATTEMPTS retries
        # (_read_chunk_with_backoff, Layer 2c) — never a chunk that
        # merely lost a single read collision on its first attempt.
        # This is the abort-rule fix from guide Section 2.2: previously
        # every chunk had exactly one attempt, so this same check was
        # really a first-pass-count check in disguise, and a sharing-
        # violation storm made it fire on 0/103 instantly. It is now
        # genuinely a "did too many chunks permanently fail" check.
        if len(chunk_payload) < max(1, total_chunks * 0.5):
            log.error(f"[Upload] Too many chunks permanently failed "
                      f"({len(chunk_payload)}/{total_chunks}, after "
                      f"per-chunk retries) for {local_path.name}. Aborting.")
            return

        file_meta["checksum"] = _sha256(local_path)
        log.debug(f"[Upload] Final checksum computed for {local_path.name}: "
                  f"{file_meta['checksum'][:16]}...")

        try:
            gsid         = _next_gsid(project)
            atomic_bundle = {
                f"{inventory_path(project)}/files/{file_uuid}": file_meta,
                f"{journal_path(project)}/{gsid}": {
                    "action": "CREATE", "uuid": file_uuid,
                    "origin": get_device_name(), "timestamp": _now_ts(),
                    "gsid": gsid, "meta": file_meta,
                },
                f"{transfer_path(project)}/{file_uuid}": {
                    "file_name":     file_meta["name"],
                    "total_chunks":  total_chunks,
                    "gsid":          gsid,
                    "status":        "UPLOAD_COMPLETE",
                    "sender":        get_device_name(),
                    "started_at":    _now_ts(),
                    "chunks":        chunk_payload,
                    "sync_progress": {s: "PENDING" for s in LIVE_STATE["registered"]
                                      if s != get_device_name()},
                },
            }
            log.debug(f"[Upload] Pushing atomic bundle (inventory+journal+transfer) "
                      f"gsid={gsid} for {local_path.name}")
            _fb_ref("/").update(atomic_bundle)

            inv = get_local_inventory(project)
            inv.setdefault("files", {})[file_uuid] = file_meta
            save_local_inventory(project, inv)
            log.info(f"[Upload] ATOMIC SUCCESS: {local_path.name} (Parallel)")
            # [MultiGate Section 4A.3] feed the rolling throughput-floor
            # tracker — live in this release: throttle_monitor.py's
            # _run_tick() reads this every tick (start_monitor() runs
            # by default from threads.py:81).
            record_file_completed(chunk_count=total_chunks,
                                   byte_count=file_meta.get("size_bytes", 0))
        except Exception as e:
            log.error(f"[Upload] Atomic push failed: {e}", exc_info=True)
    finally:
        # FIX 10: Always clear the in-flight mark, on every exit path, so the
        # watcher can process genuine future events for this path again.
        _unmark_sender_uploading(path_key)
        if not interrupted:
            DESK.done(_pend_id)

def sync_create_folder(project: str, folder_name: str, parent_uuid: str = "root") -> str:
    log.debug(f"[Sync:CREATE_FOLDER] project={project} name={folder_name!r} parent={parent_uuid}")
    folder_uuid = str(uuid.uuid4())
    now         = _now_ts()
    meta        = {
        "name":        folder_name,
        "parent_id":   parent_uuid,
        "created_at":  now,
        "modified_at": now,
    }
    gsid = _next_gsid(project)
    atomic_package = {
        f"{inventory_path(project)}/folders/{folder_uuid}": meta,
        f"{journal_path(project)}/{gsid}": {
            "action": "CREATE_FOLDER", "uuid": folder_uuid,
            "origin": get_device_name(), "timestamp": now,
            "gsid": gsid, "meta": meta,
        },
    }
    _fb_ref("/").update(atomic_package)
    inv = get_local_inventory(project)
    inv.setdefault("folders", {})[folder_uuid] = meta
    save_local_inventory(project, inv)
    log.info(f"[Sync:CREATE_FOLDER] '{folder_name}' -> uuid={folder_uuid} gsid={gsid}")
    return folder_uuid


def sync_copy(project: str, item_uuid: str, new_parent_uuid: str) -> str:
    log.debug(f"[Sync:COPY] project={project} item={item_uuid} -> new_parent={new_parent_uuid}")
    src_item = get_inventory_item(project, item_uuid)
    if not src_item:
        log.warning(f"[Sync:COPY] Source item {item_uuid} not found in inventory — aborting copy")
        return ""

    new_uuid = str(uuid.uuid4())
    new_meta = dict(src_item)
    new_meta["parent_id"]  = new_parent_uuid
    new_meta["created_at"] = _now_ts()

    gsid      = _next_gsid(project)
    inv       = get_local_inventory(project)
    item_type = "files" if item_uuid in inv.get("files", {}) else "folders"

    atomic_package = {
        f"{inventory_path(project)}/{item_type}/{new_uuid}": new_meta,
        f"{journal_path(project)}/{gsid}": {
            "action": "COPY", "uuid": item_uuid,
            "origin": get_device_name(), "timestamp": _now_ts(),
            "gsid": gsid,
            "meta": {"new_uuid": new_uuid, "new_parent_uuid": new_parent_uuid},
        },
    }
    _fb_ref("/").update(atomic_package)
    add_to_inventory(project, new_uuid, item_type, new_meta)
    log.debug(f"[Sync:COPY] {item_type} {item_uuid} -> {new_uuid} recorded in inventory/journal "
              f"gsid={gsid}")

    src_path  = uuid_to_local_path(project, item_uuid)
    dest_path = uuid_to_local_path(project, new_uuid)
    if src_path and dest_path and src_path.exists():
        try:
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            if src_path.is_file():
                shutil.copy2(str(src_path), str(dest_path))
            else:
                shutil.copytree(str(src_path), str(dest_path), dirs_exist_ok=True)
            log.info(f"[Sync:COPY] Local copy done: {src_path} -> {dest_path}")
        except Exception as e:
            log.error(f"[Sync:COPY] Local copy failed: {e}", exc_info=True)
    else:
        log.debug(f"[Sync:COPY] No local filesystem copy performed "
                  f"(src exists={bool(src_path and src_path.exists())})")

    return new_uuid


def sync_move(project: str, item_uuid: str, new_parent_uuid: str):
    log.debug(f"[Sync:MOVE] project={project} item={item_uuid} -> new_parent={new_parent_uuid}")
    inv       = get_local_inventory(project)
    item_type = "files" if item_uuid in inv.get("files", {}) else "folders"
    if item_uuid not in inv.get(item_type, {}):
        log.warning(f"[Sync:MOVE] {item_uuid} not found in local inventory — aborting move")
        return

    old_parent = inv[item_type][item_uuid].get("parent_id", "root")
    gsid       = _next_gsid(project)
    now        = _now_ts()

    atomic_package = {
        f"{inventory_path(project)}/{item_type}/{item_uuid}/parent_id": new_parent_uuid,
        f"{journal_path(project)}/{gsid}": {
            "action": "MOVE", "uuid": item_uuid,
            "origin": get_device_name(), "timestamp": now, "gsid": gsid,
            "meta": {"old_parent_uuid": old_parent, "new_parent_uuid": new_parent_uuid},
        },
    }
    _fb_ref("/").update(atomic_package)
    # SURGERY: never mutate a fetched record's field in place — a smart
    # shelf (IndexedDict) can only see a change (and correctly evict the
    # old index key + set the new one) when the record is *reassigned*.
    # Build a new record and reassign it; the shelf handles the rest.
    new_meta = dict(inv[item_type][item_uuid])
    new_meta["parent_id"] = new_parent_uuid
    inv[item_type][item_uuid] = new_meta
    save_local_inventory(project, inv)
    log.info(f"[Sync:MOVE] {item_type[:-1]} {item_uuid}: {old_parent} -> {new_parent_uuid} "
             f"gsid={gsid}")


def sync_delete(project: str, item_uuid: str):
    log.debug(f"[Sync:DELETE] project={project} item={item_uuid}")
    inv       = get_local_inventory(project)
    is_folder = item_uuid in inv.get("folders", {})
    delete_payload: dict = {}

    if is_folder:
        all_to_delete = _collect_recursive_uuids(project, item_uuid)
        log.info(f"[Sync:DELETE] {item_uuid} is a folder — recursively deleting "
                 f"{len(all_to_delete)} item(s)")
        for uid in all_to_delete:
            delete_payload[f"{inventory_path(project)}/files/{uid}"]   = None
            delete_payload[f"{inventory_path(project)}/folders/{uid}"] = None
    else:
        delete_payload[f"{inventory_path(project)}/files/{item_uuid}"] = None

    gsid = _next_gsid(project)
    delete_payload[f"{journal_path(project)}/{gsid}"] = {
        "action": "DELETE", "uuid": item_uuid,
        "origin": get_device_name(), "timestamp": _now_ts(),
        "gsid": gsid, "meta": {"recursive": is_folder},
    }
    _fb_ref("/").update(delete_payload)

    if is_folder:
        for uid in all_to_delete:
            inv.get("files",   {}).pop(uid, None)
            inv.get("folders", {}).pop(uid, None)
    else:
        inv.get("files", {}).pop(item_uuid, None)
    save_local_inventory(project, inv)
    log.info(f"[Sync:DELETE] Complete for {item_uuid} (recursive={is_folder}) gsid={gsid}")

