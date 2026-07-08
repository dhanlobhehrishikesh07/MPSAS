"""
sync_engine.stream_bridge
─────────────────────────────
Layer L4 — Orchestration: per-project Firebase stream subscriptions.

Subscribes realtime listeners for one project's Journal and Transfer nodes.
Journal events are applied synchronously (they're cheap and must stay
ordered); Transfer events are handed off to a dedicated queue + worker
thread so the fast-firing Firebase callback thread is never blocked by the
PROJECT_SYNC_LOCK-guarded state-mutation logic.

Side effect on import (preserved exactly from the original core.py): starts
the transfer-queue worker thread immediately, once, at module load time.
"""
import threading

import debug_logger as log
from .state import (
    PROJECT_SYNC_LOCK, PROJECT_SYNC_STATE, _fire_gui_update,
    _active_listeners, _ensure_project_state,
)
from .firebase_client import _fb_ref, get_device_name
from .journal import journal_path, get_checkpoint, set_checkpoint
from .transfer import transfer_path
from .replay import _apply_journal_entry

import queue

_transfer_event_queue: queue.Queue = queue.Queue()

def _transfer_queue_worker():
    log.debug("[TransferQueue] Worker thread started.")
    while True:
        try:
            project, evt_path, data = _transfer_event_queue.get()
            log.debug(f"[TransferQueue] Dequeued event project={project} path={evt_path} "
                      f"dtype={type(data).__name__}")
            _ensure_project_state(project)

            with PROJECT_SYNC_LOCK:
                if evt_path == "/":
                    if isinstance(data, list):
                        PROJECT_SYNC_STATE[project]["transfer"] = {
                            str(i): v for i, v in enumerate(data) if v is not None
                        }
                    else:
                        PROJECT_SYNC_STATE[project]["transfer"] = data if data else {}

                else:
                    parts     = evt_path.lstrip("/").split("/")
                    file_uuid = parts[0]

                    if file_uuid not in PROJECT_SYNC_STATE[project]["transfer"]:
                        PROJECT_SYNC_STATE[project]["transfer"][file_uuid] = {
                            "chunks": {}, "sync_progress": {}
                        }

                    target = PROJECT_SYNC_STATE[project]["transfer"][file_uuid]

                    if len(parts) == 1:
                        if isinstance(data, dict):
                            target.update(data)
                        else:
                            PROJECT_SYNC_STATE[project]["transfer"][file_uuid] = data
                    elif "chunks" in parts:
                        target.setdefault("chunks", {})[parts[-1]] = data
                    elif "sync_progress" in parts:
                        target.setdefault("sync_progress", {})[parts[-1]] = data
                    else:
                        if len(parts) > 1:
                            target[parts[1]] = data

            _fire_gui_update()
            _transfer_event_queue.task_done()

        except Exception as e:
            log.error(f"[TransferQueue] Critical Mirror Update Failed: {e}", exc_info=True)


threading.Thread(
    target=_transfer_queue_worker,
    daemon=True,
    name="TransferQueueProcessor",
).start()


# ══════════════════════════════════════════════════════════════════════════════
# Firebase stream for ProjectSync (Journal + Transfer per project)
# ══════════════════════════════════════════════════════════════════════════════

def subscribe_project_streams(project: str, stop_event: threading.Event):
    def _handle_journal(event):
        try:
            _on_journal_event(project, event)
        except Exception as e:
            log.error(f"[JournalStream:{project}] {e}", exc_info=True)

    def _handle_transfer(event):
        try:
            _on_transfer_event(project, event)
        except Exception as e:
            log.error(f"[TransferStream:{project}] {e}", exc_info=True)

    for path, handler in [
        (journal_path(project),  _handle_journal),
        (transfer_path(project), _handle_transfer),
    ]:
        ref = _fb_ref(path)
        if ref:
            try:
                listener = ref.listen(handler)
                _active_listeners.append(listener)
                log.info(f"[ProjectStream] Subscribed: {path}")
            except Exception as e:
                log.error(f"[ProjectStream] Subscribe failed ({path}): {e}", exc_info=True)


def _on_journal_event(project: str, event):
    data, evt_path = event.data, getattr(event, "path", "/")
    if data is None:
        log.debug(f"[JournalStream:{project}] Received null data at path={evt_path} — ignoring")
        return

    if evt_path == "/":
        if isinstance(data, dict):
            log.debug(f"[JournalStream:{project}] Full snapshot with {len(data)} entries")
            for gsid, entry in sorted(data.items()):
                if isinstance(entry, dict):
                    _process_journal_logic(project, gsid, entry)
        return

    gsid = evt_path.lstrip("/").split("/")[0]
    if gsid and isinstance(data, dict):
        _process_journal_logic(project, gsid, data)


def _process_journal_logic(project: str, gsid: str, entry: dict):
    if entry.get("origin") == get_device_name() or gsid <= get_checkpoint(project):
        log.debug(f"[Journal] Skipping gsid={gsid} (self-originated or already past checkpoint)")
        return
    try:
        _apply_journal_entry(project, gsid, entry)
        set_checkpoint(project, gsid)
        _fire_gui_update()
        log.debug(f"[Journal] Applied gsid={gsid}, checkpoint advanced")
    except Exception as e:
        log.error(f"[Journal] Apply failed: {e}", exc_info=True)


def _on_transfer_event(project: str, event):
    data     = event.data
    evt_path = getattr(event, "path", "/")
    log.debug(f"[TransferStream:{project}] Queuing event path={evt_path}")
    _transfer_event_queue.put((project, evt_path, data))

