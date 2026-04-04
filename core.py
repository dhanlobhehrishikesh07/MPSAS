"""
core.py
───────
One Click Server – Business Logic  (Phase 1 rewrite)

KEY CHANGES vs original:
  • ALL CSV dependency removed from server-presence tracking.
  • Server status (registered / online / offline) is 100% Firebase Realtime.
  • LIVE_STATE is the single source of truth, updated by Firebase streams.
  • GUI callbacks are always dispatched via root.after() — thread-safe.
  • get_status_snapshot() now includes 'server_dir' key (KeyError fix).
  • Device identity = hostname + folder name → two copies on same PC work fine.
  • CSV files are kept ONLY for the offline change-queue workflow.
"""

import threading
import csv
import json
import os
import shutil
import socket
import uuid
import datetime
from pathlib import Path

import debug_logger as log

# ─── Base paths ────────────────────────────────────────────────────────────────
APP_DIR           = Path(__file__).parent.resolve()
SERVER_DIR        = APP_DIR / "Server"
OFFLINE_TO_CHANGE = SERVER_DIR / "Offline_To_Change"

FIREBASE_KEY = APP_DIR / "serviceAccountKey.json"
FIREBASE_URL = "https://oneclickserver-abafa-default-rtdb.firebaseio.com/"

# ─── Firebase state ────────────────────────────────────────────────────────────
_firebase_ready   = False
_firebase_error   = ""
_active_listeners = []

# Firebase object fields that must never be treated as server names
_FIREBASE_META_KEYS = frozenset({
    "hostname", "registered", "registered_at", "status", "last_seen"
})

# ─── Live in-memory mirror (updated by Firebase streams) ──────────────────────
LIVE_STATE = {
    "registered": [],   # list[str]
    "online":     [],   # list[str]
    "offline":    [],   # derived: registered - online
    "projects":   {},   # dict {name: {id, allowed_servers, created_at}}
}

# ─── Thread-safe GUI callback ──────────────────────────────────────────────────
_gui_root     = None
_gui_callback = None

def set_gui_root(root):
    global _gui_root
    _gui_root = root

def set_gui_callback(cb):
    global _gui_callback
    _gui_callback = cb

def _fire_gui_update():
    """Always schedule onto the Tk main thread — never call Tk from bg thread."""
    if _gui_callback and _gui_root:
        try:
            _gui_root.after(0, _gui_callback)
        except Exception:
            pass


# ══════════════════════════════════════════════════════════════════════════════
# Firebase helpers
# ══════════════════════════════════════════════════════════════════════════════

def init_firebase(key_path: str = None) -> bool:
    global _firebase_ready, _firebase_error
    _firebase_error = ""
    key = Path(key_path) if key_path else FIREBASE_KEY
    log.debug(f"init_firebase: key={key}")
    if not key.exists():
        _firebase_error = f"Key file not found: {key}"
        log.warning(_firebase_error)
        return False
    try:
        import firebase_admin
        from firebase_admin import credentials, db as rtdb
        if firebase_admin._apps:
            log.info("Firebase already initialised – reusing existing app")
            _firebase_ready = True
            return True
        cred = credentials.Certificate(str(key))
        firebase_admin.initialize_app(cred, {"databaseURL": FIREBASE_URL})
        _firebase_ready = True
        log.info(f"Firebase connected. Project: {cred.project_id}  URL: {FIREBASE_URL}")
        return True
    except ImportError:
        _firebase_error = "firebase-admin not installed."
        log.error(_firebase_error)
    except Exception as e:
        _firebase_error = str(e)
        log.error(f"Firebase init failed: {e}", exc_info=True)
    _firebase_ready = False
    return False


def firebase_status() -> str:
    if _firebase_ready:
        return "CONNECTED ✓"
    if _firebase_error:
        return f"OFFLINE – {_firebase_error[:60]}"
    return "OFFLINE (key not loaded)"


def _fb_ref(path: str):
    if not _firebase_ready:
        log.debug(f"Firebase not ready – skipping: {path}")
        return None
    try:
        from firebase_admin import db as rtdb
        return rtdb.reference(path)
    except Exception as e:
        log.error(f"_fb_ref({path}) failed: {e}", exc_info=True)
        return None

def _fb_set(path: str, data):
    ref = _fb_ref(path)
    if ref:
        try:
            ref.set(data)
            log.debug(f"Firebase SET: {path}")
        except Exception as e:
            log.error(f"Firebase SET failed ({path}): {e}", exc_info=True)

def _fb_push(path: str, data: dict):
    ref = _fb_ref(path)
    if ref:
        try:
            ref.push(data)
            log.debug(f"Firebase PUSH: {path}")
        except Exception as e:
            log.error(f"Firebase PUSH failed ({path}): {e}", exc_info=True)

def _fb_delete(path: str):
    ref = _fb_ref(path)
    if ref:
        try:
            ref.delete()
            log.debug(f"Firebase DELETE: {path}")
        except Exception as e:
            log.error(f"Firebase DELETE failed ({path}): {e}", exc_info=True)

def _fb_get(path: str):
    ref = _fb_ref(path)
    if ref:
        try:
            return ref.get()
        except Exception as e:
            log.error(f"Firebase GET failed ({path}): {e}", exc_info=True)
    return None


# ══════════════════════════════════════════════════════════════════════════════
# Realtime stream
# ══════════════════════════════════════════════════════════════════════════════

def _is_valid_server_name(name: str) -> bool:
    s = name.strip() if name else ""
    return bool(s) and s not in _FIREBASE_META_KEYS


def _recalc_offline():
    LIVE_STATE["offline"] = [
        s for s in LIVE_STATE["registered"]
        if s not in LIVE_STATE["online"]
    ]


def _handle_infra_event(event, firebase_path: str):
    """
    Background-thread callback for Firebase stream events.
    Updates LIVE_STATE; never touches Tkinter directly.

    CRITICAL: Firebase streams fire TWO kinds of events:
      1. Full-node event  →  event.path == "/"
                             event.data == {"ServerA": {...}, "ServerB": {...}}
                             Keys are server names → safe to extract as-is.

      2. Child-update event  →  event.path == "/ServerA"  (a specific child changed)
                                event.data == {"registered": True, "hostname": ...}
                                Keys are FIELD NAMES, not server names.
                                Must NOT replace the whole list — only update that one entry.

      3. Child-delete event  →  event.path == "/ServerA"
                                event.data == None
                                Must remove that one server from the list.

    The original bug: code always did [k for k in data if _is_valid_server_name(k)]
    regardless of event.path. On a child-update, data.keys() == ["registered",
    "registered_at", "hostname"] — ALL of which are in _FIREBASE_META_KEYS, so every
    server name got filtered out and the list was wiped to [].
    """
    try:
        data      = event.data
        evt_path  = getattr(event, "path", "/")   # e.g. "/" or "/LAPTOP-KQPCUKIE_PB"
        log.debug(f"Stream  node={firebase_path}  path={evt_path}  dtype={type(data).__name__}")

        if firebase_path == "Registered_Server_Locations":
            _merge_presence_event(LIVE_STATE, "registered", evt_path, data)
            _recalc_offline()
            log.info(f"[Stream] Registered: {LIVE_STATE['registered']}")

        elif firebase_path == "Online_Servers_Activated":
            _merge_presence_event(LIVE_STATE, "online", evt_path, data)
            _recalc_offline()
            log.info(
                f"[Stream] Online={LIVE_STATE['online']}  "
                f"Offline={LIVE_STATE['offline']}"
            )

        elif firebase_path == "Projects":
            _merge_projects_event(evt_path, data)
            log.info(f"[Stream] Projects: {list(LIVE_STATE['projects'].keys())}")

        _fire_gui_update()

    except Exception as e:
        log.error(f"Stream handler error (node={firebase_path}): {e}", exc_info=True)


def _merge_presence_event(state: dict, key: str, evt_path: str, data):
    """
    Safely update a presence list (registered / online) from a stream event.

    evt_path=="/"         → full replace from top-level dict keys
    evt_path=="/SomeName" → single child added/removed
    data==None            → deletion
    """
    if evt_path == "/":
        # Full snapshot: keys at this level ARE the server names
        if data is None:
            state[key] = []
        elif isinstance(data, dict):
            state[key] = [k for k in data if _is_valid_server_name(k)]
        else:
            state[key] = []
    else:
        # Child event: evt_path is like "/LAPTOP-KQPCUKIE_PB"
        server_name = evt_path.lstrip("/")
        if not _is_valid_server_name(server_name):
            return   # ignore spurious field-level events
        current: list = state[key]
        if data is None:
            # Server removed
            if server_name in current:
                current.remove(server_name)
                log.debug(f"  [{key}] removed: {server_name}")
        else:
            # Server added or updated
            if server_name not in current:
                current.append(server_name)
                log.debug(f"  [{key}] added: {server_name}")


def _merge_projects_event(evt_path: str, data):
    """Safely update LIVE_STATE['projects'] from a stream event."""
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
            # data might be the full project dict or a sub-field update
            top = evt_path.lstrip("/")
            if "/" not in top:
                # Direct child update: data IS the project dict
                LIVE_STATE["projects"][proj_name] = data
            else:
                # Nested field update: merge into existing
                if proj_name not in LIVE_STATE["projects"]:
                    LIVE_STATE["projects"][proj_name] = {}
                if isinstance(data, dict) and isinstance(LIVE_STATE["projects"][proj_name], dict):
                    LIVE_STATE["projects"][proj_name].update(data)


def start_infrastructure_stream(server_name: str):
    """Subscribe to all Firebase paths. Call after init_firebase() succeeds."""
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


def stop_all_streams():
    global _active_listeners
    for listener in _active_listeners:
        try:
            listener.close()
        except Exception as e:
            log.error(f"Error closing listener: {e}")
    _active_listeners = []
    log.info("All Firebase streams closed")


# ══════════════════════════════════════════════════════════════════════════════
# Device identity
# ══════════════════════════════════════════════════════════════════════════════

def get_device_name() -> str:
    """
    hostname + folder-name = unique per machine AND per directory.
    Running two copies on the same PC in different folders gives different names,
    enabling multi-instance testing without any extra configuration.
    """
    try:
        name = f"{socket.gethostname()}_{APP_DIR.name}"
    except Exception:
        name = "UnknownDevice"
    log.debug(f"get_device_name: {name}")
    return name


# ══════════════════════════════════════════════════════════════════════════════
# Server lifecycle
# ══════════════════════════════════════════════════════════════════════════════

def ensure_dirs():
    for d in [SERVER_DIR, OFFLINE_TO_CHANGE, APP_DIR / "logs"]:
        d.mkdir(parents=True, exist_ok=True)
    log.debug(f"Dirs ensured: {APP_DIR}")


def register_server(name: str) -> str:
    log.section(f"REGISTER SERVER: {name}")
    ensure_dirs()
    name = name.strip()
    if not name:
        return "ERROR: Name empty"
    _fb_set(f"Registered_Server_Locations/{name}", {
        "registered":    True,
        "registered_at": _now(),
        "hostname":      name,
    })
    _ensure_change_csv(name)
    return f"Registration request sent for {name}"


def mark_online(name: str):
    """Write ONLINE status to Firebase. Stream will update LIVE_STATE for all instances."""
    log.info(f"Marking ONLINE: {name}")
    _fb_set(f"Online_Servers_Activated/{name}", {
        "status":    "online",
        "last_seen": _now(),
    })


def mark_offline(name: str):
    """Remove from Firebase. Stream will update LIVE_STATE for all instances."""
    log.info(f"Marking OFFLINE: {name}")
    _fb_delete(f"Online_Servers_Activated/{name}")


# ══════════════════════════════════════════════════════════════════════════════
# Status snapshot  (zero disk I/O – reads from LIVE_STATE mirror)
# ══════════════════════════════════════════════════════════════════════════════

def get_status_snapshot() -> dict:
    return {
        "registered":  list(LIVE_STATE["registered"]),
        "online":      list(LIVE_STATE["online"]),
        "offline":     list(LIVE_STATE["offline"]),
        "projects":    read_projects(),
        "firebase":    firebase_status(),
        "app_dir":     str(APP_DIR),
        "server_dir":  str(SERVER_DIR),   # ← was missing → KeyError crash fixed
        "key_present": FIREBASE_KEY.exists(),
    }


# ══════════════════════════════════════════════════════════════════════════════
# Projects
# ══════════════════════════════════════════════════════════════════════════════

def read_projects() -> list:
    result = []
    for name, info in LIVE_STATE["projects"].items():
        if isinstance(info, dict):
            result.append([info.get("id", 0), name, info.get("allowed_servers", "")])
    return result


def register_project(project_name: str, allowed_servers: list) -> str:
    log.section(f"REGISTER PROJECT: {project_name}")
    ensure_dirs()
    project_name = project_name.strip()
    if not project_name:
        return "ERROR: Project name cannot be empty."
    if project_name in LIVE_STATE["projects"]:
        return f"Project '{project_name}' already exists."

    ids    = [v.get("id", 0) for v in LIVE_STATE["projects"].values() if isinstance(v, dict)]
    new_id = max(ids, default=0) + 1
    srv_str = ",".join(s.strip() for s in allowed_servers if s.strip())

    proj_dir = SERVER_DIR / project_name
    for sub in ["CSV_Tables", "Images", "Videos", "Audios"]:
        (proj_dir / sub).mkdir(parents=True, exist_ok=True)

    cred = proj_dir / "Project_Credentials.txt"
    if not cred.exists():
        cred.write_text(
            f"# Credentials – {project_name}\n# Created: {_now()}\n",
            encoding="utf-8",
        )

    vc = proj_dir / "Project_Server_Side_Private_Version_Control.csv"
    if not vc.exists():
        with open(vc, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(["version", "timestamp", "server", "description"])

    idx = proj_dir / f"{project_name}_Index.csv"
    if not idx.exists():
        with open(idx, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(["type", "name", "path", "created_at"])

    _fb_set(f"Projects/{project_name}", {
        "id":              new_id,
        "allowed_servers": srv_str,
        "created_at":      _now(),
    })
    return f"Project '{project_name}' created"


def check_project_access(server_name: str, project_name: str) -> bool:
    info = LIVE_STATE["projects"].get(project_name)
    if not info or not isinstance(info, dict):
        return False
    allowed = [s.strip() for s in info.get("allowed_servers", "").split(",")]
    return server_name in allowed


def get_project_dir(project_name: str) -> Path:
    return SERVER_DIR / project_name


# ══════════════════════════════════════════════════════════════════════════════
# File / Folder import
# ══════════════════════════════════════════════════════════════════════════════

def import_file_to_project(src_path: str, project_name: str, category: str) -> str:
    src = Path(src_path)
    if not src.exists() or not src.is_file():
        return f"ERROR: Source file not found: {src}"
    dest_dir = SERVER_DIR / project_name / category
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / src.name
    if dest.exists():
        ts   = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        dest = dest_dir / f"{src.stem}_{ts}{src.suffix}"
    try:
        shutil.copy2(str(src), str(dest))
        _update_sub_index(project_name, category, dest.name, dest)
        return f"✓ Imported '{src.name}' → {project_name}/{category}/"
    except Exception as e:
        return f"ERROR: {e}"


def import_folder_to_project(src_folder: str, project_name: str, category: str) -> str:
    src = Path(src_folder)
    if not src.exists() or not src.is_dir():
        return f"ERROR: Source folder not found: {src}"
    dest_dir = SERVER_DIR / project_name / category / src.name
    try:
        if dest_dir.exists():
            _merge_dirs(src, dest_dir)
        else:
            shutil.copytree(str(src), str(dest_dir))
        return f"✓ Folder '{src.name}' imported → {project_name}/{category}/"
    except Exception as e:
        return f"ERROR: {e}"


def _update_sub_index(project_name, category, filename, full_path):
    idx = SERVER_DIR / project_name / f"{project_name}_Index.csv"
    if idx.exists():
        _append_csv_row(idx, [category, filename, str(full_path), _now()])


def _merge_dirs(src: Path, dest: Path):
    for item in src.rglob("*"):
        rel    = item.relative_to(src)
        target = dest / rel
        if item.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(str(item), str(target))


def transfer_server(source_path: str, mode: str = "copy") -> str:
    src = Path(source_path)
    if not src.exists():
        return f"ERROR: Source path not found: {src}"
    try:
        if SERVER_DIR.exists():
            _merge_dirs(src, SERVER_DIR)
        elif mode == "move":
            shutil.move(str(src), str(SERVER_DIR))
        else:
            shutil.copytree(str(src), str(SERVER_DIR))
        return f"✓ Server {'moved' if mode == 'move' else 'copied'} from\n{src}"
    except Exception as e:
        return f"ERROR: {e}"


# ══════════════════════════════════════════════════════════════════════════════
# Change workflow
# ══════════════════════════════════════════════════════════════════════════════

def record_change(project: str, operation: str, table: str,
                  row_id: str, payload: dict, applied_by: str) -> str:
    log.section(f"RECORD CHANGE: {operation} on {table}")
    offline     = list(LIVE_STATE["offline"])
    ts          = _now()
    payload_str = json.dumps(payload)
    change_id   = str(uuid.uuid4())[:12]
    count       = 0

    for srv in offline:
        _ensure_change_csv(srv)
        _append_csv_row(OFFLINE_TO_CHANGE / f"{srv}_changes.csv", [
            change_id, ts, project, operation, table,
            row_id, payload_str, applied_by, "pending"
        ])
        _fb_push(f"Offline_To_Change/{srv}", {
            "change_id": change_id, "timestamp": ts, "project": project,
            "operation": operation, "table": table, "row_id": row_id,
            "payload": payload_str, "applied_by": applied_by,
        })
        count += 1

    msg = f"Change recorded for {count} offline server(s)"
    log.info(msg)
    return msg


def apply_pending_changes(server_name: str) -> str:
    csv_path = OFFLINE_TO_CHANGE / f"{server_name}_changes.csv"
    if not csv_path.exists():
        return f"No pending changes found for '{server_name}'"
    try:
        with open(csv_path, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
    except Exception as e:
        return f"ERROR reading change CSV: {e}"

    applied = errors = 0
    for row in rows:
        if row.get("status") == "pending":
            try:
                _execute_change(row)
                row["status"] = "applied"
                applied += 1
            except Exception as e:
                log.error(f"Apply error: {e}", exc_info=True)
                row["status"] = f"error:{e}"
                errors += 1

    if rows:
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=rows[0].keys())
            w.writeheader(); w.writerows(rows)

    return f"Applied {applied} change(s)  |  Errors: {errors}"


def _execute_change(row: dict):
    log.info(
        f"EXECUTE [{row.get('operation')}]  "
        f"table={row.get('table')}  "
        f"row_id={row.get('row_id')}"
    )
    # TODO: implement actual execution


# ══════════════════════════════════════════════════════════════════════════════
# CSV helpers (change queue only)
# ══════════════════════════════════════════════════════════════════════════════

def _ensure_change_csv(name: str):
    p = OFFLINE_TO_CHANGE / f"{name}_changes.csv"
    if not p.exists():
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([
                "change_id", "timestamp", "project", "operation", "table",
                "row_id", "payload", "applied_by", "status"
            ])


def _append_csv_row(path: Path, row: list):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(row)
    except Exception as e:
        log.error(f"_append_csv_row failed ({path}): {e}", exc_info=True)


def _now() -> str:
    return datetime.datetime.now().isoformat(timespec="seconds")
