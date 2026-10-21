"""
sync_engine.infra_stream
────────────────────────────
Layer L4 — Orchestration: realtime infrastructure stream + server/project
lifecycle.

Keeps LIVE_STATE (which servers are registered/online, which projects
exist) in sync via three Firebase listeners, and owns server registration
and project creation/lookup.
"""
import debug_logger as log
from pathlib import Path
from .config import APP_DIR, SERVER_DIR, FIREBASE_KEY
from .state import LIVE_STATE, _fire_gui_update, _active_listeners
from .firebase_client import (
    _fb_ref, _fb_set, _fb_delete,
    _is_valid_server_name, get_device_name, firebase_status,
)
from .utils import _now
from .journal import _flush_checkpoint, _checkpoint_dirty

def _recalc_offline():
    LIVE_STATE["offline"] = [
        s for s in LIVE_STATE["registered"]
        if s not in LIVE_STATE["online"]
    ]


def _handle_infra_event(event, firebase_path: str):
    try:
        data     = event.data
        evt_path = getattr(event, "path", "/")
        log.debug(f"Stream  node={firebase_path}  path={evt_path}  dtype={type(data).__name__}")

        if firebase_path == "Registered_Server_Locations":
            _merge_presence_event(LIVE_STATE, "registered", evt_path, data)
            _recalc_offline()
            log.info(f"[Stream] Registered: {LIVE_STATE['registered']}")

        elif firebase_path == "Online_Servers_Activated":
            _merge_presence_event(LIVE_STATE, "online", evt_path, data)
            _recalc_offline()
            log.info(f"[Stream] Online={LIVE_STATE['online']}  Offline={LIVE_STATE['offline']}")

        elif firebase_path == "Projects":
            _merge_projects_event(evt_path, data)
            log.info(f"[Stream] Projects: {list(LIVE_STATE['projects'].keys())}")
            _ensure_project_local_folders()

        _fire_gui_update()
    except Exception as e:
        log.error(f"Stream handler error (node={firebase_path}): {e}", exc_info=True)


def _merge_presence_event(state: dict, key: str, evt_path: str, data):
    if evt_path == "/":
        if data is None:
            state[key] = []
        elif isinstance(data, dict):
            state[key] = [k for k in data if _is_valid_server_name(k)]
        else:
            state[key] = []
    else:
        server_name = evt_path.lstrip("/")
        if not _is_valid_server_name(server_name):
            log.debug(f"  [{key}] ignoring invalid server name in event path: {server_name!r}")
            return
        current: list = state[key]
        if data is None:
            if server_name in current:
                current.remove(server_name)
                log.debug(f"  [{key}] removed: {server_name}")
        else:
            if server_name not in current:
                current.append(server_name)
                log.debug(f"  [{key}] added: {server_name}")


def _merge_projects_event(evt_path: str, data):
    if evt_path == "/":
        if data is None:
            LIVE_STATE["projects"] = {}
        elif isinstance(data, dict):
            LIVE_STATE["projects"] = data
    else:
        proj_name = evt_path.lstrip("/").split("/")[0]
        if not proj_name:
            return
        if data is None:
            LIVE_STATE["projects"].pop(proj_name, None)
        else:
            top = evt_path.lstrip("/")
            if "/" not in top:
                LIVE_STATE["projects"][proj_name] = data
            else:
                if proj_name not in LIVE_STATE["projects"]:
                    LIVE_STATE["projects"][proj_name] = {}
                if isinstance(data, dict) and isinstance(LIVE_STATE["projects"][proj_name], dict):
                    LIVE_STATE["projects"][proj_name].update(data)


def _ensure_project_local_folders():
    for proj_name in list(LIVE_STATE["projects"].keys()):
        proj_dir = SERVER_DIR / proj_name
        if not proj_dir.exists():
            try:
                proj_dir.mkdir(parents=True, exist_ok=True)
                log.info(f"[Sync] Created local folder for project: {proj_name}")
            except Exception as e:
                log.error(f"[Sync] Failed to create folder {proj_dir}: {e}")


def start_infrastructure_stream(server_name: str):
    paths = [
        "Registered_Server_Locations",
        "Online_Servers_Activated",
        "Projects",
    ]
    for path in paths:
        ref = _fb_ref(path)
        if ref:
            try:
                listener = ref.listen(lambda event, p=path: _handle_infra_event(event, p))
                _active_listeners.append(listener)
                log.info(f"Stream subscribed: {path}")
            except Exception as e:
                log.error(f"Stream subscribe failed ({path}): {e}", exc_info=True)


def close_listeners():
    """Close every Firebase listener (task 6D-5, D1). Split out of
    stop_all_streams() because listener.close() can block for 9 to 60 seconds
    (measured on the owner's Windows run, 2026-10-20 and 21) while it waits for
    the stream thread. threads.py runs this on its own thread so the drain
    clock is not held up behind it.

    NOTE: uses .clear() rather than rebinding `_active_listeners = []`.
    This list is owned by state.py and shared with stream_bridge.py (both
    modules import the same list object). Rebinding the name here would
    only repoint this module's local import alias, leaving stream_bridge.py
    still looking at the old (now orphaned) list — a real bug that a naive
    split could introduce. Mutating in place keeps every importer looking
    at the same object, exactly as it behaved as a single shared global in
    one file."""
    for listener in list(_active_listeners):
        try:
            listener.close()
        except Exception as e:
            log.error(f"Error closing listener: {e}", exc_info=True)
    log.debug(f"[Stream] Closed {len(_active_listeners)} listener(s)")
    _active_listeners.clear()


def flush_dirty_checkpoints():
    """Write every checkpoint that changed since its last write (the second
    half of the old stop_all_streams(); fast, never blocks on the network
    stream)."""
    for project in list(_checkpoint_dirty.keys()):
        if _checkpoint_dirty.get(project):
            try:
                _flush_checkpoint(project)
                log.debug(f"[Stream] Flushed dirty checkpoint for '{project}' on shutdown")
            except Exception as e:
                log.warning(f"[Stream] Checkpoint flush failed for '{project}' on shutdown: {e}")


def stop_all_streams():
    """Close the listeners, then flush dirty checkpoints (unchanged behavior;
    the engine stop now calls the two halves separately)."""
    close_listeners()
    flush_dirty_checkpoints()
    log.info("All Firebase streams closed")


# ══════════════════════════════════════════════════════════════════════════════
# Server lifecycle
# ══════════════════════════════════════════════════════════════════════════════

def ensure_dirs():
    for d in [SERVER_DIR, APP_DIR / "logs"]:
        d.mkdir(parents=True, exist_ok=True)
    log.debug(f"Dirs ensured: {APP_DIR}")


def register_server(name: str) -> str:
    log.section(f"REGISTER SERVER: {name}")
    ensure_dirs()
    name = name.strip()
    if not name:
        log.warning("[Server] register_server called with empty name — aborting")
        return "ERROR: Name empty"
    _fb_set(f"Registered_Server_Locations/{name}", {
        "registered":    True,
        "registered_at": _now(),
        "hostname":      name,
    })
    log.info(f"[Server] Registration request sent for '{name}'")
    return f"Registration request sent for {name}"


def mark_online(name: str):
    log.info(f"Marking ONLINE: {name}")
    _fb_set(f"Online_Servers_Activated/{name}", {
        "status":    "online",
        "last_seen": _now(),
    })


def mark_offline(name: str):
    log.info(f"Marking OFFLINE: {name}")
    _fb_delete(f"Online_Servers_Activated/{name}")


def get_status_snapshot() -> dict:
    return {
        "registered":  list(LIVE_STATE["registered"]),
        "online":      list(LIVE_STATE["online"]),
        "offline":     list(LIVE_STATE["offline"]),
        "projects":    read_projects(),
        "firebase":    firebase_status(),
        "app_dir":     str(APP_DIR),
        "server_dir":  str(SERVER_DIR),
        "key_present": FIREBASE_KEY.exists(),
    }


# ══════════════════════════════════════════════════════════════════════════════
# Projects
# ══════════════════════════════════════════════════════════════════════════════

def read_projects() -> list:
    result = []
    for name, info in LIVE_STATE["projects"].items():
        if isinstance(info, dict):
            result.append([info.get("id", 0), name])
    return result


def register_project(project_name: str) -> str:
    log.section(f"REGISTER PROJECT: {project_name}")
    ensure_dirs()
    project_name = project_name.strip()
    if project_name in LIVE_STATE["projects"]:
        log.debug(f"[Project] '{project_name}' already exists — skipping creation")
        return f"Project '{project_name}' already exists."

    (SERVER_DIR / project_name).mkdir(parents=True, exist_ok=True)
    ids    = [v.get("id", 0) for v in LIVE_STATE["projects"].values() if isinstance(v, dict)]
    new_id = max(ids, default=0) + 1
    log.debug(f"[Project] Assigning new_id={new_id} to '{project_name}'")

    atomic_init = {
        f"Projects/{project_name}":              {"id": new_id, "created_at": _now(), "creator": get_device_name()},
        f"ProjectSync/{project_name}/inventory": {"files": {}, "folders": {}},
    }
    _fb_ref("/").update(atomic_init)
    log.info(f"[Project] '{project_name}' created atomically (id={new_id})")
    return f"Project '{project_name}' created atomically."


def get_project_dir(project_name: str) -> Path:
    return SERVER_DIR / project_name

