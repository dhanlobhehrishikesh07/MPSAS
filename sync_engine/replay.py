"""
sync_engine.replay
─────────────────────
Layer L3 — Journal replay (bootstrap for a device coming back online).

On startup/reconnect, fetches the whole journal, filters to entries newer
than this device's saved checkpoint, and applies each one in order via the
apply_* handlers (skipping entries this device itself originated). Also
provides the dispatcher used by the live stream path (stream_bridge.py).
"""
import debug_logger as log
from .firebase_client import _fb_get, get_device_name
from .journal import get_checkpoint, set_checkpoint, journal_path
from .apply_ops import (
    _apply_create_folder, _apply_create_file, _apply_move,
    _apply_copy, _apply_delete,
)

def replay_journal(project: str):
    checkpoint   = get_checkpoint(project)
    log.info(f"[Replay] Project={project}  checkpoint={checkpoint or 'NONE'}")

    journal_data = _fb_get(journal_path(project))
    if not journal_data or not isinstance(journal_data, dict):
        log.info(f"[Replay] No journal entries for {project}")
        return

    entries     = sorted(journal_data.items(), key=lambda x: x[0])
    new_entries = [(gsid, e) for gsid, e in entries if gsid > checkpoint]

    if not new_entries:
        log.info(f"[Replay] {project} is fully synced.")
        return

    log.info(f"[Replay] Applying {len(new_entries)} missed entries for {project}")

    for gsid, entry in new_entries:
        if entry.get("origin") == get_device_name():
            set_checkpoint(project, gsid)
            continue
        try:
            _apply_journal_entry(project, gsid, entry)
            set_checkpoint(project, gsid)
        except Exception as e:
            log.error(f"[Replay] Failed to apply gsid={gsid}: {e}", exc_info=True)


def _apply_journal_entry(project: str, gsid: str, entry: dict):
    action    = entry.get("action", "")
    item_uuid = entry.get("uuid", "")
    meta      = entry.get("meta", {})

    log.info(f"[Apply] {action} uuid={item_uuid} from {entry.get('origin')}")

    if action == "CREATE_FOLDER":
        _apply_create_folder(project, item_uuid, meta)
    elif action == "CREATE":
        _apply_create_file(project, item_uuid, meta, gsid)
    elif action == "MOVE":
        _apply_move(project, item_uuid, meta)
    elif action == "COPY":
        _apply_copy(project, item_uuid, meta)
    elif action == "DELETE":
        _apply_delete(project, item_uuid, meta)
    else:
        log.warning(f"[Apply] Unknown action: {action}")

