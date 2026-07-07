"""
sync_engine.transfer
───────────────────────
Layer L2 — Transfer index (one of the "3-index" system).

Tracks chunk-by-chunk upload/download progress for a specific file transfer
and which receivers have confirmed completion, so the sender knows when it
is safe to delete the temporary chunks from Google Drive (see janitor.py).
"""
import debug_logger as log
from .utils import _now_ts
from .firebase_client import _fb_set, get_device_name
from .state import LIVE_STATE

def transfer_path(project: str) -> str:
    return f"ProjectSync/{project}/transfer"

def init_transfer_entry(project: str, file_uuid: str, total_chunks: int,
                        file_name: str, file_size: int, gsid: str):
    all_servers   = list(LIVE_STATE["registered"])
    sync_progress = {srv: "PENDING" for srv in all_servers if srv != get_device_name()}
    entry = {
        "file_name":     file_name,
        "file_size":     file_size,
        "total_chunks":  total_chunks,
        "gsid":          gsid,
        "status":        "IN_PROGRESS",
        "started_at":    _now_ts(),
        "sender":        get_device_name(),
        "sync_progress": sync_progress,
        "chunks":        {},
    }
    _fb_set(f"{transfer_path(project)}/{file_uuid}", entry)
    log.info(f"[Transfer] Init relay for {file_name} ({total_chunks} chunks)")


def update_transfer_chunk(project: str, file_uuid: str, chunk_idx: int,
                           gdrive_id: str, chunk_hash: str):
    _fb_set(f"{transfer_path(project)}/{file_uuid}/chunks/{chunk_idx}", {
        "gdrive_id":   gdrive_id,
        "hash":        chunk_hash,
        "status":      "READY",
        "uploaded_at": _now_ts(),
    })


def mark_transfer_server_done(project: str, file_uuid: str, server_name: str):
    _fb_set(
        f"{transfer_path(project)}/{file_uuid}/sync_progress/{server_name}",
        "COMPLETED"
    )

