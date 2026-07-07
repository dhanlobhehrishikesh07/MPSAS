"""
sync_engine.transfer
───────────────────────
Layer L2 — Transfer index (one of the "3-index" system).

Tracks chunk-by-chunk upload/download progress for a specific file transfer
and which receivers have confirmed completion, so the sender knows when it
is safe to delete the temporary chunks from Google Drive (see janitor.py).

LOGGING NOTE: this module owns the per-transfer "who has finished
downloading this file" ledger, so every state change here is logged with
enough context (file_uuid, chunk index, server name) to reconstruct the
full lifecycle of one file transfer purely from the log file.
"""
import debug_logger as log
from .utils import _now_ts
from .firebase_client import _fb_set, _fb_transaction, get_device_name
from .state import LIVE_STATE


def transfer_path(project: str) -> str:
    return f"ProjectSync/{project}/transfer"


def _increment_rev(current_rev):
    """Transaction update function for firebase_client._fb_transaction:
    given the current value at .../rev (possibly None if this is the first
    write), returns the next monotonic version. ISSUE 1 FIX — Surgery 2:
    every Transfer-entry write stamps a new rev via this same atomic path,
    so concurrent chunk-writers can never race to the same rev number."""
    return (current_rev or 0) + 1


def init_transfer_entry(project: str, file_uuid: str, total_chunks: int,
                        file_name: str, file_size: int, gsid: str):
    all_servers   = list(LIVE_STATE["registered"])
    this_device   = get_device_name()
    sync_progress = {srv: "PENDING" for srv in all_servers if srv != this_device}
    entry = {
        "file_name":     file_name,
        "file_size":     file_size,
        "total_chunks":  total_chunks,
        "gsid":          gsid,
        "status":        "IN_PROGRESS",
        "started_at":    _now_ts(),
        # ISSUE 1 FIX — Surgery 2: monotonic per-entry version stamp. Lets
        # stream_bridge.py's merge logic tell a newer write from a stale one
        # without having to correctly classify every possible Firebase
        # message shape (full snapshot vs. patch) — a higher rev always
        # wins, a lower/equal rev is ignored, full stop.
        "rev":           1,
        "sender":        this_device,
        "sync_progress": sync_progress,
        "chunks":        {},
    }
    log.debug(f"[Transfer] init_transfer_entry: project='{project}' file_uuid={file_uuid} "
              f"file_name={file_name!r} size={file_size}B chunks={total_chunks} gsid={gsid} "
              f"rev=1 pending_receivers={list(sync_progress.keys())}")
    _fb_set(f"{transfer_path(project)}/{file_uuid}", entry)
    log.info(f"[Transfer] Init relay for {file_name} ({total_chunks} chunks, {file_size} bytes) "
             f"-> {len(sync_progress)} receiver(s) pending: {list(sync_progress.keys())}")


def update_transfer_chunk(project: str, file_uuid: str, chunk_idx: int,
                           gdrive_id: str, chunk_hash: str):
    log.debug(f"[Transfer] update_transfer_chunk: project='{project}' file_uuid={file_uuid} "
              f"chunk_idx={chunk_idx} gdrive_id={gdrive_id} chunk_hash={chunk_hash} -> status=READY")
    _fb_set(f"{transfer_path(project)}/{file_uuid}/chunks/{chunk_idx}", {
        "gdrive_id":   gdrive_id,
        "hash":        chunk_hash,
        "status":      "READY",
        "uploaded_at": _now_ts(),
    })
    # ISSUE 1 FIX — Surgery 2: bump the entry's rev atomically (Firebase
    # transaction, retried by the SDK on conflicting concurrent writes) every
    # time a chunk lands, so the merge rule on the receiving side stays
    # universal and message-shape-independent.
    new_rev = _fb_transaction(f"{transfer_path(project)}/{file_uuid}/rev", _increment_rev)
    log.debug(f"[Transfer] update_transfer_chunk: chunk {chunk_idx} of {file_uuid} marked READY "
              f"on Firebase, rev -> {new_rev!r}")


def mark_transfer_server_done(project: str, file_uuid: str, server_name: str):
    log.debug(f"[Transfer] mark_transfer_server_done: project='{project}' file_uuid={file_uuid} "
              f"server={server_name} -> COMPLETED")
    _fb_set(
        f"{transfer_path(project)}/{file_uuid}/sync_progress/{server_name}",
        "COMPLETED"
    )
    log.info(f"[Transfer] {server_name} confirmed COMPLETED for file_uuid={file_uuid} in '{project}'")
