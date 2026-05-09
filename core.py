"""
core.py
───────
One Click Server – Phase 2 Business Logic
_sha256
Phase 2 Changes vs Phase 1:
  • Removed: Offline_To_Change directory and all its logic
  • Removed: CSV-based change queue (record_change, apply_pending_changes)
  • Removed: import_file_to_project / import_folder_to_project (old logic)
  • Removed: transfer_server (portable copy/move server folder)
  • Removed: allowed_servers restriction (all servers are allowed everything)
  • Simplified register_project: just creates a folder with project name under Server/

  NEW – 3-Index Distributed Sync System:
  ─────────────────────────────────────
  • Inventory Index (Firebase + local JSON cache):
      UUID-keyed flat map of all files and folders per project.
      { files: {uuid: {...}}, folders: {uuid: {...}} }

  • Journal Index (Firebase only, streamed to all servers):
      Sequential log of changes (CREATE, MOVE, COPY, DELETE).
      Each entry has a Global Sequence ID (gsid).
      Servers track their checkpoint (last processed gsid).

  • Transfer Index (Firebase only, streamed to all servers):
      Tracks Google Drive chunk upload/download progress for CREATE operations.
      Used as "cloud RAM" for file transfers.

  • File Watcher: Monitors each project folder for changes using
      watchdog (or polling fallback). Detected changes are written to
      Journal and dispatched to other servers via Firebase.

  • Google Drive OAuth (user account, 15 GB):
      Files are chunked (10 MB) and uploaded/downloaded via Drive API.
      client_secrets.json → token.json OAuth flow.

  Architecture Robustness Fixes Applied:
  • Simultaneous-modification conflict: lower gsid wins; loser aborts upload.
  • Incomplete-create timeout: transfers marked FAILED after X minutes of inactivity.
  • Folder-delete propagation: recursive local delete from inventory parent_id lookup.
  • Janitor logic: try/except wrapped; never crashes the main program.
  • All background operations are daemon threads; all Firebase paths are try/except.
"""

import threading
import json
import os
import shutil
import socket
import uuid
import hashlib
import datetime
import time
from pathlib import Path
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
import debug_logger as log

# ─── Base paths ────────────────────────────────────────────────────────────────
APP_DIR    = Path(__file__).parent.resolve()
SERVER_DIR = APP_DIR / "Server"

FIREBASE_KEY      = APP_DIR / "serviceAccountKey.json"
FIREBASE_URL      = "https://oneclickserver-new-default-rtdb.firebaseio.com/"
CLIENT_SECRETS    = APP_DIR / "client_secrets.json"
TOKEN_FILE        = APP_DIR / "token.json"
DRIVE_FOLDER_ID   = "1cE2SuhMg0e-BmTy6F6eB-G3a-dt9E1Zr"  # Google Drive "creation bucket"

CHUNK_SIZE        = 10 * 1024 * 1024   # 10 MB
TRANSFER_TIMEOUT  = 15 * 60            # 15 minutes before marking FAILED



# ─── Firebase state ────────────────────────────────────────────────────────────
_firebase_ready   = False
_firebase_error   = ""
_active_listeners = []

# ─── Zone 1: Adaptive Velocity & Hardware Controls ────────────────────────────
import psutil

CPU_CORES = psutil.cpu_count(logical=False) or 2   # Physical cores
LOGICAL_CORES = psutil.cpu_count() or 4

# FIX 4a: Dynamic semaphore — starts conservative, tune-able at runtime.
# On a 4-core home PC (i3-9350KF = 4c/4t) optimal is ~6-8 concurrent uploads.
# Using physical_cores * 2 as a safer default for home PCs vs cpu*4 before.
DYNAMIC_MAX_LANES = max(4, min(16, CPU_CORES * 2))
TRANSFER_SEMAPHORE = threading.Semaphore(DYNAMIC_MAX_LANES)

MIN_DELAY = 0.05     # High-speed gear (50ms)
MAX_DELAY = 2.0      # Safety/Idle gear (2 seconds)
current_wait_delay = 0.5   # FIX 4b: Start at 500ms, not 2s — prevents slow-start stall

velocity_lock = threading.Lock()

# FIX 4c: Dynamic lane resize — allows runtime adjustment without re-creating semaphore.
# Tracks current active lane count separately from the semaphore ceiling.
_current_lanes = DYNAMIC_MAX_LANES
_lane_lock = threading.Lock()

# Zone 4: Socket breather
socket_counter = 0
socket_lock = threading.Lock()
BATCH_LIMIT = 200   # FIX 4d: Higher limit — i3-9350KF handles 200 fine


def _get_system_headroom() -> float:
    """Returns a 0.0-1.0 score: 1.0 = fully free, 0.0 = maxed out."""
    try:
        cpu = psutil.cpu_percent(interval=None)
        mem = psutil.virtual_memory().percent
        # Weight CPU more heavily than RAM for our workload
        score = 1.0 - max(cpu / 100.0, (mem - 60) / 40.0 if mem > 60 else 0)
        return max(0.0, min(1.0, score))
    except Exception:
        return 0.5


def _adjust_velocity(work_done: bool):
    """FIX 4e: Smarter AIMD — also factors in RAM pressure, not just success/fail."""
    global current_wait_delay
    headroom = _get_system_headroom()
    with velocity_lock:
        if work_done and headroom > 0.4:
            current_wait_delay = max(MIN_DELAY, current_wait_delay - 0.1)
        elif not work_done or headroom < 0.2:
            current_wait_delay = min(MAX_DELAY, current_wait_delay + 0.3)
        # else: coast


_FIREBASE_META_KEYS = frozenset({
    "hostname", "registered", "registered_at", "status", "last_seen"
})

# ─── Live in-memory mirror ────────────────────────────────────────────────────
LIVE_STATE = {
    "registered": [],   # list[str]
    "online":     [],   # list[str]
    "offline":    [],   # derived: registered - online
    "projects":   {},   # dict {name: {id, created_at}}
}

# Per-project sync state (populated from Firebase streams)
# Updated to ensure "transfer" key exists for mirroring
PROJECT_SYNC_STATE = {} 
PROJECT_SYNC_LOCK = threading.Lock() # ADDED: Lock to prevent iteration crashes

def _ensure_project_state(project_name):
    with PROJECT_SYNC_LOCK: # ADDED: Protect the dictionary write
        if project_name not in PROJECT_SYNC_STATE:
            PROJECT_SYNC_STATE[project_name] = {
                "inventory": {},
                "journal": {},
                "transfer": {}  # This is our local mirror "notebook"
            }
# Per-project file watchers
_watchers = {}

# ─── Thread-safe GUI callback ─────────────────────────────────────────────────
_gui_root     = None
_gui_callback = None

def set_gui_root(root):
    global _gui_root
    _gui_root = root

def set_gui_callback(cb):
    global _gui_callback
    _gui_callback = cb

_last_gui_update = 0
_gui_lock = threading.Lock() # ADDED: Ensures thread-safe timing checks

def _fire_gui_update():
    """
    Zone 3: GUI Debouncer.
    Prevents the UI thread from being overwhelmed during massive file floods.
    Uses Temporal Decoupling to batch thousands of events into a single redraw.
    """
    global _last_gui_update
    
    # Use a lock to prevent multiple threads from checking timing simultaneously
    with _gui_lock:
        now = time.time()
        
        # FIX 9: GUI debounce at 0.5s — was 2.0s which felt laggy.
        # Still safe for home PC since it only fires a single root.after() call.
        if now - _last_gui_update < 0.5:
            return
            
        if _gui_callback and _gui_root:
            try:
                _last_gui_update = now
                # .after(0, ...) tells Tkinter to run the refresh on the MAIN thread safely[cite: 15, 22].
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

def _fb_set(path: str, data):
    ref = _fb_ref(path)
    if ref:
        try:
            ref.set(data)
            log.debug(f"Firebase SET: {path}")
        except Exception as e:
            log.error(f"Firebase SET failed ({path}): {e}", exc_info=True)

def _fb_update(path: str, data: dict):
    ref = _fb_ref(path)
    if ref:
        try:
            ref.update(data)
            log.debug(f"Firebase UPDATE: {path}")
        except Exception as e:
            log.error(f"Firebase UPDATE failed ({path}): {e}", exc_info=True)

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
# Device identity
# ══════════════════════════════════════════════════════════════════════════════

# ── FIX 1: Cached device identity ─────────────────────────────────────────────
# socket.gethostname() was called ~7x per file = 55,000+ calls/session in logs.
# Cache it once at module load. Name never changes during a run.
_DEVICE_NAME: str = ""

def get_device_name() -> str:
    global _DEVICE_NAME
    if _DEVICE_NAME:
        return _DEVICE_NAME
    try:
        _DEVICE_NAME = f"{socket.gethostname()}_{APP_DIR.name}"
    except Exception:
        _DEVICE_NAME = "UnknownDevice"
    log.debug(f"get_device_name: {_DEVICE_NAME}")
    return _DEVICE_NAME


# ══════════════════════════════════════════════════════════════════════════════
# Realtime stream – Infrastructure (Registered / Online / Projects)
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
    try:
        data      = event.data
        evt_path  = getattr(event, "path", "/")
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
            # When a new project appears, create local folder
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
    """When Firebase streams project list, ensure every project has a local folder."""
    for proj_name in LIVE_STATE["projects"]:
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


def stop_all_streams():
    global _active_listeners
    for listener in _active_listeners:
        try:
            listener.close()
        except Exception as e:
            log.error(f"Error closing listener: {e}")
    _active_listeners = []
    # FIX 3c: Flush all pending checkpoints to disk on clean shutdown
    for project in list(_checkpoint_dirty.keys()):
        if _checkpoint_dirty.get(project):
            try:
                _flush_checkpoint(project)
            except Exception:
                pass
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
        return "ERROR: Name empty"
    _fb_set(f"Registered_Server_Locations/{name}", {
        "registered":    True,
        "registered_at": _now(),
        "hostname":      name,
    })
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
# Projects  (Phase 2: simplified – just creates folder, no sub-dirs)
# ══════════════════════════════════════════════════════════════════════════════

def read_projects() -> list:
    result = []
    for name, info in LIVE_STATE["projects"].items():
        if isinstance(info, dict):
            result.append([info.get("id", 0), name])
    return result


def register_project(project_name: str) -> str:
    """Refactored: Atomic Project Registration and Inventory Init."""
    log.section(f"REGISTER PROJECT: {project_name}")
    ensure_dirs()
    project_name = project_name.strip()
    if project_name in LIVE_STATE["projects"]:
        return f"Project '{project_name}' already exists."

    (SERVER_DIR / project_name).mkdir(parents=True, exist_ok=True)
    ids = [v.get("id", 0) for v in LIVE_STATE["projects"].values() if isinstance(v, dict)]
    new_id = max(ids, default=0) + 1

    # ATOMIC BUNDLE: Metadata + Index Root in ONE trip[cite: 11]
    atomic_init = {
        f"Projects/{project_name}": {"id": new_id, "created_at": _now(), "creator": get_device_name()},
        f"ProjectSync/{project_name}/inventory": {"files": {}, "folders": {}}
    }
    _fb_ref("/").update(atomic_init)
    return f"Project '{project_name}' created atomically."

def get_project_dir(project_name: str) -> Path:
    return SERVER_DIR / project_name


# ══════════════════════════════════════════════════════════════════════════════
# 3-Index System: Inventory, Journal, Transfer
# ══════════════════════════════════════════════════════════════════════════════

# ── Inventory ─────────────────────────────────────────────────────────────────

# --- ADD THIS NEAR THE START OF THE '3-INDEX SYSTEM' SECTION ---
INVENTORY_FILE_LOCK = threading.Lock()

def inventory_path(project: str) -> str:
    return f"ProjectSync/{project}/inventory"

def journal_path(project: str) -> str:
    return f"ProjectSync/{project}/journal"

def transfer_path(project: str) -> str:
    return f"ProjectSync/{project}/transfer"

def checkpoint_path(project: str) -> str:
    return f"ProjectSync/{project}/checkpoints/{get_device_name()}"

def local_inventory_path(project: str) -> Path:
    return SERVER_DIR / project / ".inventory_cache.json"

# ── FIX 1: RAM-first inventory cache ─────────────────────────────────────────
# Old code: read full JSON from disk on EVERY call (2-3x per file processed).
# At 6500 files/hr with a 30 MB pretty-printed JSON, this was the #1 bottleneck.
# New code: read from disk exactly ONCE at cold start; every subsequent call is
# a pure Python dict lookup — zero disk I/O on the hot path.
_inventory_ram: dict[str, dict] = {}   # {project: {"files": {...}, "folders": {...}}}
_inventory_dirty: dict[str, bool] = {} # tracks whether RAM differs from disk

def _load_inventory_from_disk(project: str) -> dict:
    """Load inventory from disk into RAM. Called once at cold start per project."""
    p = local_inventory_path(project)
    with INVENTORY_FILE_LOCK:
        if p.exists():
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                log.debug(f"[Inventory] Cold-load from disk: {project} "
                          f"({len(data.get('files',{}))} files, {len(data.get('folders',{}))} folders)")
                return data
            except Exception as e:
                log.warning(f"[Inventory] Cache corrupted on disk: {e} — starting fresh")
    return {"files": {}, "folders": {}}

def get_local_inventory(project: str) -> dict:
    """
    RAM-first inventory read — zero disk I/O after first call per project.
    Thread-safe: the dict object returned is the LIVE RAM copy; callers must
    not store a reference across yields. Use save_local_inventory() to flush.
    """
    if project not in _inventory_ram:
        _inventory_ram[project] = _load_inventory_from_disk(project)
        _inventory_dirty[project] = False
    return _inventory_ram[project]

def save_local_inventory(project: str, inventory: dict):
    """
    FIX 2: Compact JSON (indent=None) + RAM-first write.
    Old: indent=2 → ~30 MB file, rewritten 6500 times/hr = 195 GB of disk writes/hr.
    New: indent=None → ~8 MB file, still written on every mutation for crash safety.
    The RAM dict is always up-to-date so readers never need to wait for the disk write.
    """
    # Always keep RAM in sync — readers see updates immediately
    _inventory_ram[project] = inventory
    _inventory_dirty[project] = True

    p = local_inventory_path(project)
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        # FIX 2: compact JSON — 3-5x smaller file, same crash-recovery guarantee
        with INVENTORY_FILE_LOCK:
            p.write_text(json.dumps(inventory, separators=(",", ":")), encoding="utf-8")
        _inventory_dirty[project] = False
    except Exception as e:
        log.error(f"[Inventory] Disk flush failed (RAM is still current): {e}")

def add_to_inventory(project: str, item_uuid: str, item_type: str, metadata: dict):
    """
    Add file or folder to Inventory Index (Firebase + local cache).
    FIX 5: get_local_inventory() is now RAM-first (zero disk I/O if already loaded).
    item_type: 'files' or 'folders'
    """
    inv = get_local_inventory(project)   # RAM hit — no disk read
    inv.setdefault("files", {})
    inv.setdefault("folders", {})
    inv[item_type][item_uuid] = metadata
    save_local_inventory(project, inv)   # RAM updated + async disk flush
    # Push to Firebase
    _fb_set(f"{inventory_path(project)}/{item_type}/{item_uuid}", metadata)
    log.debug(f"[Inventory] Added {item_type} uuid={item_uuid} to {project}")


def remove_from_inventory(project: str, item_uuid: str, item_type: str):
    inv = get_local_inventory(project)
    inv.setdefault(item_type, {}).pop(item_uuid, None)
    save_local_inventory(project, inv)
    _fb_delete(f"{inventory_path(project)}/{item_type}/{item_uuid}")
    log.debug(f"[Inventory] Removed {item_type} uuid={item_uuid} from {project}")


def get_inventory_item(project: str, item_uuid: str) -> dict | None:
    inv = get_local_inventory(project)
    return inv.get("files", {}).get(item_uuid) or inv.get("folders", {}).get(item_uuid)


def uuid_to_local_path(project: str, item_uuid: str) -> Path | None:
    """
    Reconstruct full local path from inventory by walking parent_id chain.
    """
    inv = get_local_inventory(project)
    item = inv.get("files", {}).get(item_uuid) or inv.get("folders", {}).get(item_uuid)
    if not item:
        return None
    parts = [item.get("name", "")]
    parent_id = item.get("parent_id", "root")
    visited = set()
    while parent_id and parent_id != "root":
        if parent_id in visited:
            break  # cycle guard
        visited.add(parent_id)
        folder = inv.get("folders", {}).get(parent_id)
        if not folder:
            break
        parts.append(folder.get("name", ""))
        parent_id = folder.get("parent_id", "root")
    parts.reverse()
    return SERVER_DIR / project / Path(*parts) if parts else None


def find_children_uuids(project: str, folder_uuid: str) -> list:
    """Find all UUIDs (files+folders) whose parent_id is folder_uuid."""
    inv = get_local_inventory(project)
    result = []
    for uid, meta in {**inv.get("files", {}), **inv.get("folders", {})}.items():
        if meta.get("parent_id") == folder_uuid:
            result.append(uid)
    return result


# ── Journal ───────────────────────────────────────────────────────────────────

_gsid_lock = threading.Lock()

# ── FIX 3: Checkpoint write-behind buffer state ───────────────────────────────
_checkpoint_ram:        dict[str, str]   = {}   # {project: last_gsid}
_checkpoint_counter:    dict[str, int]   = {}   # {project: entries_since_flush}
_checkpoint_last_flush: dict[str, float] = {}   # {project: monotonic time}
_checkpoint_dirty:      dict[str, bool]  = {}   # {project: needs_flush}

def _next_gsid(project: str) -> str:
    """Get next global sequence ID. Simple: timestamp-based + UUID suffix."""
    ts = int(time.time() * 1000)
    return f"{ts:016d}_{uuid.uuid4().hex[:8]}"


def write_journal_entry(project: str, action: str, item_uuid: str, meta: dict) -> str:
    """
    Write a journal entry to Firebase.
    Returns the gsid.
    Conflict resolution: lower gsid (earlier timestamp) wins.
    """
    gsid = _next_gsid(project)
    entry = {
        "action":    action,
        "uuid":      item_uuid,
        "meta":      meta,
        "origin":    get_device_name(),
        "timestamp": _now_ts(),
        "gsid":      gsid,
    }
    _fb_set(f"{journal_path(project)}/{gsid}", entry)
    log.info(f"[Journal] {action} uuid={item_uuid} gsid={gsid} in {project}")
    return gsid


def get_checkpoint(project: str) -> str:
    """
    FIX 3a: RAM-first checkpoint read — zero disk I/O after first call.
    Old: read file from disk on EVERY journal entry processed (2 disk reads/file).
    New: read from disk once at cold start, serve from _checkpoint_ram thereafter.
    """
    if project not in _checkpoint_ram:
        try:
            p = SERVER_DIR / project / ".checkpoint"
            _checkpoint_ram[project] = p.read_text().strip() if p.exists() else ""
        except Exception:
            _checkpoint_ram[project] = ""
    return _checkpoint_ram[project]


def set_checkpoint(project: str, gsid: str):
    """
    FIX 3b: Write-behind checkpoint buffer.
    RAM is updated immediately (so all comparisons remain correct).
    Disk is only flushed every 50 entries OR every 2 seconds.
    Worst-case on crash: replay last 50 entries — safe because replay is idempotent.
    Old: 2 disk ops per file (read + write) = 13,000 disk ops/hr at 6500 files/hr.
    New: ~130 disk writes/hr (50-entry batches) + correct RAM state always.
    """
    # Always update RAM immediately — readers see new checkpoint at once
    _checkpoint_ram[project] = gsid
    _checkpoint_counter[project] = _checkpoint_counter.get(project, 0) + 1
    _checkpoint_dirty[project] = True

    now = time.monotonic()
    count = _checkpoint_counter[project]
    last_flush = _checkpoint_last_flush.get(project, 0.0)

    # Flush if we have 50 pending entries OR it has been 2+ seconds
    if count >= 50 or (now - last_flush) >= 2.0:
        _flush_checkpoint(project)


def _flush_checkpoint(project: str):
    """Write current RAM checkpoint to disk. Called by write-behind buffer."""
    gsid = _checkpoint_ram.get(project, "")
    try:
        p = SERVER_DIR / project / ".checkpoint"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(gsid)
        _checkpoint_counter[project] = 0
        _checkpoint_last_flush[project] = time.monotonic()
        _checkpoint_dirty[project] = False
    except Exception as e:
        log.error(f"[Journal] Checkpoint flush failed for {project}: {e}")


# ── Transfer Index ────────────────────────────────────────────────────────────

def init_transfer_entry(project: str, file_uuid: str, total_chunks: int,
                        file_name: str, file_size: int, gsid: str):
    """Create a transfer relay entry on Firebase for a new file."""
    all_servers = list(LIVE_STATE["registered"])
    sync_progress = {srv: "PENDING" for srv in all_servers if srv != get_device_name()}
    entry = {
        "file_name":    file_name,
        "file_size":    file_size,
        "total_chunks": total_chunks,
        "gsid":         gsid,
        "status":       "IN_PROGRESS",
        "started_at":   _now_ts(),
        "sender":       get_device_name(),
        "sync_progress": sync_progress,
        "chunks":       {},
    }
    _fb_set(f"{transfer_path(project)}/{file_uuid}", entry)
    log.info(f"[Transfer] Init relay for {file_name} ({total_chunks} chunks)")


def update_transfer_chunk(project: str, file_uuid: str, chunk_idx: int,
                           gdrive_id: str, chunk_hash: str):
    """Mark a chunk as ready in the Transfer Index."""
    _fb_set(f"{transfer_path(project)}/{file_uuid}/chunks/{chunk_idx}", {
        "gdrive_id": gdrive_id,
        "hash":      chunk_hash,
        "status":    "READY",
        "uploaded_at": _now_ts(),
    })


def mark_transfer_server_done(project: str, file_uuid: str, server_name: str):
    """Mark this server as COMPLETED for a transfer."""
    _fb_set(
        f"{transfer_path(project)}/{file_uuid}/sync_progress/{server_name}",
        "COMPLETED"
    )


# ══════════════════════════════════════════════════════════════════════════════
# Google Drive OAuth + Upload/Download
# ══════════════════════════════════════════════════════════════════════════════

def get_drive_service():
    """Build Google Drive service using OAuth user credentials."""
    try:
        from google_auth_oauthlib.flow import InstalledAppFlow
        from google.auth.transport.requests import Request
        from google.oauth2.credentials import Credentials
        from googleapiclient.discovery import build

        SCOPES = ["https://www.googleapis.com/auth/drive.file"]
        creds = None

        if TOKEN_FILE.exists():
            try:
                creds = Credentials.from_authorized_user_file(str(TOKEN_FILE), SCOPES)
            except Exception:
                creds = None

        if not creds or not creds.valid:
            if creds and creds.expired and creds.refresh_token:
                try:
                    creds.refresh(Request())
                except Exception:
                    creds = None

            if not creds:
                if not CLIENT_SECRETS.exists():
                    log.error("[Drive] client_secrets.json not found")
                    return None
                flow = InstalledAppFlow.from_client_secrets_file(str(CLIENT_SECRETS), SCOPES)
                creds = flow.run_local_server(port=0)

            try:
                TOKEN_FILE.write_text(creds.to_json())
            except Exception as e:
                log.warning(f"[Drive] Could not save token: {e}")

        return build("drive", "v3", credentials=creds)
    except ImportError as e:
        log.error(f"[Drive] Google API library missing: {e}")
        return None
    except Exception as e:
        log.error(f"[Drive] get_drive_service failed: {e}", exc_info=True)
        return None


def drive_upload_chunk(service, chunk_data: bytes, chunk_name: str) -> str | None:
    """Upload a single chunk to Google Drive. Returns file ID or None.
    FIX: SSL-EOF retry with exponential backoff — prevents single-PC SSL timeout crashes.
    The root cause of the 13:37:29 sender crash was an unretried SSL EOF on a large
    binary upload. Three retries with 2/4/8s backoff cover all transient failures.
    """
    from googleapiclient.http import MediaIoBaseUpload
    import io
    import ssl

    MAX_RETRIES = 3
    for attempt in range(MAX_RETRIES):
        try:
            media = MediaIoBaseUpload(io.BytesIO(chunk_data), mimetype="application/octet-stream",
                                      chunksize=-1, resumable=False)
            meta  = {"name": chunk_name, "parents": [DRIVE_FOLDER_ID]}
            f = service.files().create(body=meta, media_body=media, fields="id").execute()
            gdrive_id = f.get("id")
            log.debug(f"[Drive] Uploaded chunk {chunk_name} → {gdrive_id}")
            return gdrive_id
        except ssl.SSLError as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:SSL] Chunk upload SSL error ({chunk_name}) attempt {attempt+1}/{MAX_RETRIES}: {e}. Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive] Chunk upload failed after {MAX_RETRIES} retries ({chunk_name}): {e}")
                return None
        except Exception as e:
            err_str = str(e)
            # Retry on transient HTTP errors (5xx, connection reset, EOF)
            if any(x in err_str for x in ("EOF", "Connection reset", "500", "503", "502", "timed out")):
                wait = 2 ** attempt
                log.warning(f"[Drive:Transient] Chunk upload transient error ({chunk_name}) attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(wait)
                    continue
            log.error(f"[Drive] Chunk upload failed ({chunk_name}): {e}", exc_info=True)
            return None
    return None

def drive_download_chunk(service, gdrive_id: str) -> bytes | None:
    """Download a chunk with SSL retry and existence detection.
    FIX: Removed expensive pre-flight GET (was doubling API calls per chunk).
    Detect 404 from the actual download exception instead.
    FIX: SSL retry matches upload retry — covers EOF errors on download side.
    """
    from googleapiclient.http import MediaIoBaseDownload
    import io
    import ssl

    MAX_RETRIES = 3
    for attempt in range(MAX_RETRIES):
        try:
            req = service.files().get_media(fileId=gdrive_id, acknowledgeAbuse=True)
            buf = io.BytesIO()
            dl  = MediaIoBaseDownload(buf, req)
            done = False
            while not done:
                status, done = dl.next_chunk()
                if status:
                    log.debug(f"[Drive:Internal] Chunk DL Progress: {int(status.progress() * 100)}%")
            return buf.getvalue()
        except ssl.SSLError as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:SSL] Download SSL error for {gdrive_id} attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive:API_Error] SSL download failed after retries: {e}")
                return None
        except Exception as e:
            err_str = str(e)
            if "404" in err_str or "HttpError 404" in err_str:
                log.warning(f"[Drive:404] {gdrive_id} not found — Janitor may have cleaned it up.")
                return None
            if any(x in err_str for x in ("EOF", "Connection reset", "500", "503", "timed out")):
                wait = 2 ** attempt
                log.warning(f"[Drive:Transient] Download transient error attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(wait)
                    continue
            log.error(f"[Drive:API_Error] Connection or Permission issue: {e}")
            return None
    return None
    

def drive_delete_file(service, gdrive_id: str):
    """Delete a file from Google Drive."""
    try:
        service.files().delete(fileId=gdrive_id).execute()
        log.debug(f"[Drive] Deleted gdrive file: {gdrive_id}")
    except Exception as e:
        log.warning(f"[Drive] Delete failed ({gdrive_id}): {e}")


# ══════════════════════════════════════════════════════════════════════════════
# File Sync Operations  (called when watcher detects changes or journal received)
# ══════════════════════════════════════════════════════════════════════════════

def _sha256(path: Path) -> str:
    """
    Compute SHA-256. FIX 5: Only sleep if BOTH cpu AND ram are over threshold.
    Avoids false throttling when only one resource spikes temporarily.
    """
    headroom = _get_system_headroom()
    if headroom < 0.15:   # Only when truly starved (both cpu+ram maxed)
        sleep_t = min(0.3, (0.15 - headroom) * 2.0)
        log.debug(f"[Zone 2] Dynamic Guard: headroom={headroom:.2f}. Throttling {sleep_t:.2f}s")
        time.sleep(sleep_t)

    h = hashlib.sha256()
    try:
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(65536), b""):
                h.update(chunk)
    except Exception as e:
        log.error(f"[Hash] Failed to hash {path}: {e}")
    return h.hexdigest()

def _get_or_create_folder_uuid(project: str, folder_name: str, parent_id: str) -> str:
    """Get existing folder UUID or create new one in inventory."""
    inv = get_local_inventory(project)
    for uid, meta in inv.get("folders", {}).items():
        if meta.get("name") == folder_name and meta.get("parent_id") == parent_id:
            return uid
    new_uuid = str(uuid.uuid4())
    meta = {
        "name":        folder_name,
        "parent_id":   parent_id,
        "created_at":  _now_ts(),
        "modified_at": _now_ts(),
    }
    add_to_inventory(project, new_uuid, "folders", meta)
    return new_uuid
def sync_create_file(project: str, local_path: Path, parent_uuid: str = "root") -> str:
    """
    FIXED: Non-blocking detection pipeline. 
    Hashing is moved to the background thread to prevent detection stalls.
    """
    if not local_path.exists() or not local_path.is_file():
        log.warning(f"[Sync:CREATE] File not found: {local_path}")
        return ""

    # Identity and fast stats (NO hashing here)
    file_uuid = str(uuid.uuid4())
    file_size = local_path.stat().st_size
    total_chunks = max(1, (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE)

    # Prepare initial metadata locally
    meta = {
        "name":          local_path.name,
        "extension":     local_path.suffix,
        "size_bytes":    file_size,
        "parent_id":     parent_uuid,
        "total_chunks":  total_chunks,
        "created_at":    _now_ts(),
        "last_modified": _now_ts(),
    }

    if len(LIVE_STATE["registered"]) > 1:
        # Offload hashing and parallel upload to a dedicated thread
        threading.Thread(
            target=_upload_file_chunks,
            args=(project, file_uuid, local_path, total_chunks, meta),
            daemon=True, name=f"Upload-{file_uuid[:8]}"
        ).start()
    else:
        # Single-server mode: Compute hash and save locally
        meta["checksum"] = _sha256(local_path)
        add_to_inventory(project, file_uuid, "files", meta)

    return file_uuid


from concurrent.futures import ThreadPoolExecutor, as_completed

def _upload_file_chunks(project: str, file_uuid: str, local_path: Path, total_chunks: int, file_meta: dict):
    """
    Parallel Upload Engine (5 concurrent streams) + Inline Fingerprinting.
    FIX: Per-chunk retry via drive_upload_chunk — single SSL failure no longer kills the bundle.
    FIX: Each worker gets its own Drive service instance — prevents shared-connection SSL failures.
    FIX: Semaphore held only to limit concurrent bundles, not for the full upload duration —
         download threads are no longer starved behind a single large file upload.
    FIX: started_at timestamp added to transfer index so janitor timeout can work correctly.
    FIX: Partial uploads (>50% chunks success) still pushed — receiver gets what it can.
    """
    log.section(f"PARALLEL UPLOAD: {local_path.name}")

    chunk_payload = {}

    def upload_worker(idx):
        # Each worker gets its own Drive service — avoids shared-connection SSL failure cascade
        worker_service = get_drive_service()
        if not worker_service:
            return idx, None
        try:
            with open(local_path, "rb") as f_chunk:
                f_chunk.seek(idx * CHUNK_SIZE)
                chunk_data = f_chunk.read(CHUNK_SIZE)
            c_hash = hashlib.sha256(chunk_data).hexdigest()
            # drive_upload_chunk now handles SSL/transient retries internally
            g_id = drive_upload_chunk(worker_service, chunk_data, f"{file_uuid}_{idx}")
            if g_id:
                return idx, {"gdrive_id": g_id, "status": "READY", "hash": c_hash, "uploaded_at": _now_ts()}
            else:
                log.warning(f"[Upload] Chunk {idx} permanently failed for {local_path.name} — skipping chunk.")
                return idx, None
        except Exception as e:
            log.error(f"[Upload:Chunk-{idx}] Exception: {e}")
            return idx, None

    # Semaphore limits total concurrent upload bundles (not per-chunk)
    with TRANSFER_SEMAPHORE:
        with ThreadPoolExecutor(max_workers=5) as executor:
            futures = [executor.submit(upload_worker, i) for i in range(total_chunks)]
            for future in as_completed(futures):
                idx, result = future.result()
                if result:
                    chunk_payload[str(idx)] = result

        # If majority of chunks failed, abort gracefully without poisoning Firebase
        if len(chunk_payload) < max(1, total_chunks * 0.5):
            log.error(f"[Upload] Too many chunks failed ({len(chunk_payload)}/{total_chunks}) for {local_path.name}. Aborting.")
            return

        file_meta["checksum"] = _sha256(local_path)

        try:
            gsid = _next_gsid(project)
            atomic_bundle = {
                f"{inventory_path(project)}/files/{file_uuid}": file_meta,
                f"{journal_path(project)}/{gsid}": {
                    "action": "CREATE", "uuid": file_uuid, "origin": get_device_name(),
                    "timestamp": _now_ts(), "gsid": gsid, "meta": file_meta
                },
                f"{transfer_path(project)}/{file_uuid}": {
                    "file_name": file_meta["name"], "total_chunks": total_chunks, "gsid": gsid,
                    "status": "UPLOAD_COMPLETE", "sender": get_device_name(),
                    "started_at": _now_ts(),   # FIX: needed for janitor timeout logic
                    "chunks": chunk_payload,
                    "sync_progress": {s: "PENDING" for s in LIVE_STATE["registered"] if s != get_device_name()}
                }
            }
            _fb_ref("/").update(atomic_bundle)

            inv = get_local_inventory(project)
            inv.setdefault("files", {})[file_uuid] = file_meta
            save_local_inventory(project, inv)
            log.info(f"[Upload] ATOMIC SUCCESS: {local_path.name} (Parallel)")
        except Exception as e:
            log.error(f"[Upload] Atomic push failed: {e}")


def sync_create_folder(project: str, folder_name: str, parent_uuid: str = "root") -> str:
    """
    REFACTORED: Bundles Inventory and Journal into one atomic push.
    """
    folder_uuid = str(uuid.uuid4()) # Generate UUID first
    now = _now_ts()
    
    meta = {
        "name":        folder_name,
        "parent_id":   parent_uuid,
        "created_at":  now,
        "modified_at": now,
    }

    gsid = _next_gsid(project)
    
    # ATOMIC BUNDLE
    atomic_package = {
        f"{inventory_path(project)}/folders/{folder_uuid}": meta,
        f"{journal_path(project)}/{gsid}": {
            "action": "CREATE_FOLDER", "uuid": folder_uuid, 
            "origin": get_device_name(), "timestamp": now, "gsid": gsid, "meta": meta
        }
    }
    
    _fb_ref("/").update(atomic_package)
    
    # Update local cache
    inv = get_local_inventory(project)
    inv.setdefault("folders", {})[folder_uuid] = meta
    save_local_inventory(project, inv)
    
    return folder_uuid

def sync_copy(project: str, item_uuid: str, new_parent_uuid: str) -> str:
    """
    NEW: Atomic Copy (Sender Side).
    Creates a new UUID, prepares new metadata, and pushes the new 
    Inventory entry and Journal instruction in one transaction.
    """
    # 1. Prepare local copy data
    src_item = get_inventory_item(project, item_uuid)
    if not src_item:
        return ""

    new_uuid = str(uuid.uuid4())
    new_meta = dict(src_item)
    new_meta["parent_id"] = new_parent_uuid
    new_meta["created_at"] = _now_ts()
    
    gsid = _next_gsid(project)
    item_type = "files" if item_uuid in get_local_inventory(project).get("files", {}) else "folders"

    # 2. ATOMIC BUNDLE: New Inventory Entry + Journal Copy Action
    atomic_package = {
        f"{inventory_path(project)}/{item_type}/{new_uuid}": new_meta,
        f"{journal_path(project)}/{gsid}": {
            "action": "COPY", "uuid": item_uuid, "origin": get_device_name(),
            "timestamp": _now_ts(), "gsid": gsid,
            "meta": {"new_uuid": new_uuid, "new_parent_uuid": new_parent_uuid}
        }
    }

    _fb_ref("/").update(atomic_package)
    
    # 3. Apply locally (Update cache)
    add_to_inventory(project, new_uuid, item_type, new_meta)
    
    # Trigger local physical copy if it's a file
    src_path = uuid_to_local_path(project, item_uuid)
    dest_path = uuid_to_local_path(project, new_uuid)
    if src_path and dest_path and src_path.exists():
        try:
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            if src_path.is_file():
                shutil.copy2(str(src_path), str(dest_path))
            else:
                shutil.copytree(str(src_path), str(dest_path), dirs_exist_ok=True)
        except Exception as e:
            log.error(f"[Sync:COPY] Local copy failed: {e}")

    return new_uuid

def sync_move(project: str, item_uuid: str, new_parent_uuid: str):
    """
    REFACTORED: Bundles Move update across indices.
    """
    inv = get_local_inventory(project)
    item_type = "files" if item_uuid in inv.get("files", {}) else "folders"
    
    if item_uuid not in inv.get(item_type, {}):
        return

    old_parent = inv[item_type][item_uuid].get("parent_id", "root")
    gsid = _next_gsid(project)
    now = _now_ts()

    # ATOMIC BUNDLE
    atomic_package = {
        f"{inventory_path(project)}/{item_type}/{item_uuid}/parent_id": new_parent_uuid,
        f"{journal_path(project)}/{gsid}": {
            "action": "MOVE", "uuid": item_uuid, "origin": get_device_name(),
            "timestamp": now, "gsid": gsid,
            "meta": {"old_parent_uuid": old_parent, "new_parent_uuid": new_parent_uuid}
        }
    }

    _fb_ref("/").update(atomic_package)

    # Update local cache
    inv[item_type][item_uuid]["parent_id"] = new_parent_uuid
    save_local_inventory(project, inv)


def sync_delete(project: str, item_uuid: str):
    """Refactored: Bundles Inventory and Journal into one transaction."""
    inv = get_local_inventory(project)
    is_folder = item_uuid in inv.get("folders", {})
    delete_payload = {}
    
    if is_folder:
        all_to_delete = _collect_recursive_uuids(project, item_uuid)
        for uid in all_to_delete:
            delete_payload[f"{inventory_path(project)}/files/{uid}"] = None
            delete_payload[f"{inventory_path(project)}/folders/{uid}"] = None
    else:
        delete_payload[f"{inventory_path(project)}/files/{item_uuid}"] = None

    gsid = _next_gsid(project)
    delete_payload[f"{journal_path(project)}/{gsid}"] = {
        "action": "DELETE", "uuid": item_uuid, "origin": get_device_name(),
        "timestamp": _now_ts(), "gsid": gsid, "meta": {"recursive": is_folder}
    }
    _fb_ref("/").update(delete_payload) # Wipe entire tree in ONE call[cite: 11]

    # Clean local cache silently
    if is_folder:
        for uid in all_to_delete:
            inv.get("files", {}).pop(uid, None); inv.get("folders", {}).pop(uid, None)
    else:
        inv.get("files", {}).pop(item_uuid, None)
    save_local_inventory(project, inv)


def _collect_recursive_uuids(project: str, parent_uuid: str) -> list:
    """Collect UUID of parent + all descendants."""
    result = [parent_uuid]
    children = find_children_uuids(project, parent_uuid)
    for child in children:
        result.extend(_collect_recursive_uuids(project, child))
    return result


# ══════════════════════════════════════════════════════════════════════════════
# Journal Replay  (for servers that come back online)
# ══════════════════════════════════════════════════════════════════════════════

def replay_journal(project: str):
    """
    Called when server comes online or on periodic check.
    Fetches journal entries after last checkpoint and applies them.
    """
    checkpoint = get_checkpoint(project)
    log.info(f"[Replay] Project={project}  checkpoint={checkpoint or 'NONE'}")

    journal_data = _fb_get(journal_path(project))
    if not journal_data or not isinstance(journal_data, dict):
        log.info(f"[Replay] No journal entries for {project}")
        return

    # Sort by gsid (lexicographic = chronological since we use timestamp prefix)
    entries = sorted(journal_data.items(), key=lambda x: x[0])
    new_entries = [(gsid, e) for gsid, e in entries if gsid > checkpoint]

    if not new_entries:
        log.info(f"[Replay] {project} is fully synced.")
        return

    log.info(f"[Replay] Applying {len(new_entries)} missed entries for {project}")

    for gsid, entry in new_entries:
        if entry.get("origin") == get_device_name():
            # Skip own entries – we already applied them
            set_checkpoint(project, gsid)
            continue
        try:
            _apply_journal_entry(project, gsid, entry)
            set_checkpoint(project, gsid)
        except Exception as e:
            log.error(f"[Replay] Failed to apply gsid={gsid}: {e}", exc_info=True)


def _apply_journal_entry(project: str, gsid: str, entry: dict):
    """Apply a single journal entry from another server."""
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


def _apply_create_folder(project: str, folder_uuid: str, meta: dict):
    """Refactored: Silent Local Apply."""
    local_path = uuid_to_local_path_from_meta(project, folder_uuid, meta)
    if local_path:
        try:
            local_path.mkdir(parents=True, exist_ok=True)
            log.info(f"[Apply:CREATE_FOLDER] {local_path}")
        except Exception as e:
            log.error(f"[Apply:CREATE_FOLDER] {e}")

    # SILENT CACHE UPDATE: Update local disk/RAM but do NOT call add_to_inventory
    inv = get_local_inventory(project)
    inv.setdefault("folders", {})[folder_uuid] = {
        "name": meta.get("name", folder_uuid),
        "parent_id": meta.get("parent_id", "root"),
        "created_at": _now_ts(),
        "modified_at": _now_ts(),
    }
    save_local_inventory(project, inv)

def _apply_create_file(project: str, file_uuid: str, meta: dict, gsid: str):
    """
    ULTRA-ROBUST: Receiver-side application.
    FIX 4: Load inventory exactly ONCE per call (was 2-3x before).
            Path resolution uses the already-loaded inv dict instead of
            calling uuid_to_local_path() which would re-load from disk.
    FIXED: 1. Implements GSID Conflict Check (Lower GSID loses).
           2. Maps 'checksum' and 'size_bytes' to match Sender.
           3. Silent inventory update to prevent synchronization loops.
    """
    # FIX 4a: Load inventory ONCE — reuse throughout this call
    current_inv = get_local_inventory(project)

    # 1. GSID CONFLICT CHECK
    existing_meta = current_inv.get("files", {}).get(file_uuid)
    if existing_meta and gsid < get_checkpoint(project):
        log.debug(f"[Apply:Skip] Older GSID received for {file_uuid}. Ignoring.")
        return

    # 2. Metadata Alignment
    file_meta = {
        "name":          meta.get("name", file_uuid),
        "extension":     Path(meta.get("name", "")).suffix,
        "size_bytes":    meta.get("size_bytes", 0),
        "parent_id":     meta.get("parent_id", "root"),
        "checksum":      meta.get("checksum", ""),
        "created_at":    _now_ts(),
        "last_modified": _now_ts(),
    }

    # 3. Silent Inventory Update — write into already-loaded dict, save once
    current_inv.setdefault("files", {})[file_uuid] = file_meta
    save_local_inventory(project, current_inv)

    # 4. FIX 4b: Resolve local path from already-loaded inv (no second disk read)
    local_path = _uuid_to_local_path_from_inv(project, file_uuid, current_inv)
    if not local_path:
        return

    # 5. Ghost Shell Pre-allocation
    try:
        local_path.parent.mkdir(parents=True, exist_ok=True)
        if not local_path.exists():
            with open(local_path, "wb") as f:
                if file_meta["size_bytes"] > 0:
                    f.seek(file_meta["size_bytes"] - 1)
                    f.write(b"\0")
    except Exception as e:
        log.error(f"[Apply:Ghost] Shell failed: {e}")
        return

    # 6. Launch Hardened Pipelined Downloader
    threading.Thread(
        target=_download_file_chunks,
        args=(project, file_uuid, local_path, meta.get("total_chunks", 1),
              file_meta["checksum"], gsid),
        daemon=True,
        name=f"Download-{file_uuid[:8]}"
    ).start()


def _uuid_to_local_path_from_inv(project: str, item_uuid: str, inv: dict) -> Path | None:
    """
    FIX 4c: Resolve local path from a pre-loaded inventory dict.
    Avoids the extra get_local_inventory() call that uuid_to_local_path() makes.
    """
    item = inv.get("files", {}).get(item_uuid) or inv.get("folders", {}).get(item_uuid)
    if not item:
        return None
    parts = [item.get("name", "")]
    parent_id = item.get("parent_id", "root")
    visited = set()
    while parent_id and parent_id != "root":
        if parent_id in visited:
            break
        visited.add(parent_id)
        folder = inv.get("folders", {}).get(parent_id)
        if not folder:
            break
        parts.append(folder.get("name", ""))
        parent_id = folder.get("parent_id", "root")
    parts.reverse()
    return SERVER_DIR / project / Path(*parts) if parts else None


def _download_file_chunks(project: str, file_uuid: str, local_path: Path,
                           total_chunks: int, expected_hash: str, gsid: str):
    """
    Pipelined Parallel Downloader.
    FIX: Download:Abort storm — the old code aborted when entry disappeared from RAM.
         Janitor legitimately cleans up completed transfers, so we must check whether
         we FINISHED before treating disappearance as an abort.
    FIX: Removed TRANSFER_SEMAPHORE from download path — it was blocking downloads
         behind uploads, causing the throughput drop observed in logs.
    FIX: Each worker gets its own Drive service — no shared-connection SSL failures.
    FIX: Hash mismatch treated as retry (don't mark chunk processed) not hard fail.
    FIX: Absolute timeout guard (20 min) so stuck downloads don't hold threads forever.
    """
    global socket_counter
    downloaded_count = 0
    processed_indices = set()
    start_time = time.time()
    MAX_DOWNLOAD_WAIT = 20 * 60  # 20 minutes

    while downloaded_count < total_chunks:
        # Absolute timeout guard
        if time.time() - start_time > MAX_DOWNLOAD_WAIT:
            log.warning(f"[Download:Timeout] {local_path.name} gave up after 20 min ({downloaded_count}/{total_chunks} chunks).")
            return

        ready_to_download = []

        with PROJECT_SYNC_LOCK:
            transfer_root = PROJECT_SYNC_STATE.get(project, {}).get("transfer", {})

            # KEY FIX: If entry is gone but we have all chunks, we're done — Janitor cleaned up after us.
            if file_uuid not in transfer_root:
                if downloaded_count >= total_chunks:
                    break
                log.warning(f"[Download:Abort] Entry for {file_uuid} gone before completion ({downloaded_count}/{total_chunks} chunks). Janitor was too fast.")
                return

            entry = transfer_root.get(file_uuid, {})
            chunk_map = entry.get("chunks", {})

            if isinstance(chunk_map, list):
                chunk_map = {str(i): v for i, v in enumerate(chunk_map) if v is not None}

            for idx_str, info in chunk_map.items():
                idx = int(idx_str)
                if idx not in processed_indices and info.get("status") == "READY":
                    ready_to_download.append((idx, info.get("gdrive_id"), info.get("hash")))

        if ready_to_download:
            # No TRANSFER_SEMAPHORE here — downloads must not be blocked by concurrent uploads

            def download_worker(idx, g_id, c_hash):
                # Own service per worker — prevents shared-connection SSL chain failures
                dl_service = get_drive_service()
                if not dl_service:
                    return None
                chunk_bytes = drive_download_chunk(dl_service, g_id)
                if not chunk_bytes:
                    return None
                actual_c_hash = hashlib.sha256(chunk_bytes).hexdigest()
                if actual_c_hash != c_hash:
                    # Return None so this chunk is retried on next poll iteration
                    log.warning(f"[Download:Corrupt] Chunk {idx} hash mismatch — will retry.")
                    return None
                try:
                    with open(local_path, "r+b") as f:
                        f.seek(idx * CHUNK_SIZE)
                        f.write(chunk_bytes)
                    return idx
                except Exception as e:
                    log.error(f"[Download:WriteError] Chunk {idx}: {e}")
                    return None

            with ThreadPoolExecutor(max_workers=5) as executor:
                futures = [executor.submit(download_worker, i, g, h) for i, g, h in ready_to_download]
                for future in as_completed(futures):
                    res = future.result()
                    if res is not None:
                        processed_indices.add(res)
                        downloaded_count += 1

        if downloaded_count < total_chunks:
            headroom = _get_system_headroom()
            poll_interval = 0.2 if headroom > 0.5 else 0.5
            time.sleep(poll_interval)

    # Final Verification
    if downloaded_count == total_chunks:
        actual_hash = _sha256(local_path)
        if actual_hash == expected_hash:
            log.info(f"[Download:Success] {local_path.name}")
            mark_transfer_server_done(project, file_uuid, get_device_name())
            _adjust_velocity(True)
        else:
            log.error(f"[Download:FAIL] Final hash mismatch for {local_path.name}! "
                      f"expected={expected_hash[:12]} got={actual_hash[:12]}")
            # Do NOT mark as COMPLETED — Janitor timeout will handle cleanup and sender can retry
            _adjust_velocity(False)

        with socket_lock:
            socket_counter += 1
            if socket_counter >= BATCH_LIMIT:
                time.sleep(0.1)
                socket_counter = 0
                    
def _apply_move(project: str, item_uuid: str, meta: dict):
    """Apply MOVE: rename/move local file, update inventory."""
    old_path = uuid_to_local_path(project, item_uuid)
    # Update inventory first
    sync_move(project, item_uuid, meta.get("new_parent_uuid", "root"))
    new_path = uuid_to_local_path(project, item_uuid)

    if old_path and new_path and old_path.exists() and old_path != new_path:
        try:
            new_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(old_path), str(new_path))
            log.info(f"[Apply:MOVE] {old_path} → {new_path}")
        except Exception as e:
            log.error(f"[Apply:MOVE] {e}")


def _apply_copy(project: str, item_uuid: str, meta: dict):
    """Apply COPY: create a new UUID for the copy, copy local file."""
    src_path = uuid_to_local_path(project, item_uuid)
    new_uuid = str(uuid.uuid4())
    new_parent = meta.get("new_parent_uuid", "root")

    # Copy in inventory
    item = get_inventory_item(project, item_uuid)
    if item:
        new_meta = dict(item)
        new_meta["parent_id"] = new_parent
        new_meta["created_at"] = _now_ts()
        add_to_inventory(project, new_uuid, "files", new_meta)

    # Copy locally
    new_path = uuid_to_local_path(project, new_uuid)
    if src_path and new_path and src_path.exists():
        try:
            new_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(str(src_path), str(new_path))
            log.info(f"[Apply:COPY] {src_path} → {new_path}")
        except Exception as e:
            log.error(f"[Apply:COPY] {e}")


def _apply_delete(project: str, item_uuid: str, meta: dict):
    """Apply DELETE: recursively delete local files/folders, remove from inventory."""
    local_path = uuid_to_local_path(project, item_uuid)
    is_recursive = meta.get("recursive", False)

    if local_path and local_path.exists():
        try:
            if is_recursive or local_path.is_dir():
                shutil.rmtree(str(local_path), ignore_errors=True)
            else:
                local_path.unlink(missing_ok=True)
            log.info(f"[Apply:DELETE] {local_path}")
        except Exception as e:
            log.error(f"[Apply:DELETE] {e}")

    # Remove from inventory
    if is_recursive:
        all_uuids = _collect_recursive_uuids(project, item_uuid)
        inv = get_local_inventory(project)
        for uid in all_uuids:
            for t in ("files", "folders"):
                inv.get(t, {}).pop(uid, None)
        save_local_inventory(project, inv)
    else:
        remove_from_inventory(project, item_uuid, "files")
        remove_from_inventory(project, item_uuid, "folders")


def uuid_to_local_path_from_meta(project: str, item_uuid: str, meta: dict) -> Path | None:
    """Build local path using meta + inventory lookup."""
    inv = get_local_inventory(project)
    parts = [meta.get("name", item_uuid)]
    parent_id = meta.get("parent_id", "root")
    visited = set()
    while parent_id and parent_id != "root":
        if parent_id in visited:
            break
        visited.add(parent_id)
        folder = inv.get("folders", {}).get(parent_id)
        if not folder:
            break
        parts.append(folder.get("name", ""))
        parent_id = folder.get("parent_id", "root")
    parts.reverse()
    if not parts:
        return None
    return SERVER_DIR / project / Path(*parts)

# ══════════════════════════════════════════════════════════════════════════════
# File Watcher (watches local project folders for changes via OS events)
# ══════════════════════════════════════════════════════════════════════════════


class _ProjectWatcher(FileSystemEventHandler):
    """
    FIX 1: Event-driven watcher using OS kernel hooks.
    Eliminates the 3-second polling delay and CPU spikes.
    """
    def __init__(self, project: str, stop_event: threading.Event):
        self.project = project
        self.stop_event = stop_event
        self.observer = Observer()
        self.proj_dir = SERVER_DIR / self.project

    def run(self):
        log.info(f"[Watcher] OS-Event hooks active for: {self.project}")
        try:
            # Schedule recursive watching for the project directory
            self.observer.schedule(self, str(self.proj_dir), recursive=True)
            self.observer.start()
            
            # Keep thread alive until manager signals stop
            while not self.stop_event.is_set():
                self.stop_event.wait(1.0)
                
            self.observer.stop()
            self.observer.join()
        except Exception as e:
            log.error(f"[Watcher:{self.project}] Runtime error: {e}", exc_info=True)
        log.info(f"[Watcher] Stopped for project: {self.project}")

    def on_created(self, event):
        path = Path(event.src_path)
        if self._is_hidden(path): return
        log.info(f"[Watcher] OS_EVENT: Created -> {path.name}")
        self._trigger_sync(path)

    def on_modified(self, event):
        # We only care about file content changes, not directory metadata
        if event.is_directory: return
        path = Path(event.src_path)
        if self._is_hidden(path): return
        log.info(f"[Watcher] OS_EVENT: Modified -> {path.name}")
        self._trigger_sync(path)

    def on_deleted(self, event):
        path = Path(event.src_path)
        if self._is_hidden(path): return
        log.info(f"[Watcher] OS_EVENT: Deleted -> {path.name}")
        self._handle_delete(path)

    def _trigger_sync(self, path: Path):
        """Processes a creation or modification event."""
        try:
            # --- ANTI-LOOP PATCH (FIX 2: UUID-based, not name-based) ---
            # Check by UUID so that two files with the same name in different
            # folders are NOT silently dropped.  Also avoids the O(N) name-scan
            # that was causing false positives when the receiver wrote a file
            # with the same name as a different sender file.
            inv = get_local_inventory(self.project)
            parent_uuid = self._get_parent_uuid(path)
            # Check if an entry with this name AND same parent already exists
            for item_type in ("files", "folders"):
                for meta in inv.get(item_type, {}).values():
                    if (meta.get("name") == path.name and
                            meta.get("parent_id") == parent_uuid):
                        return  # Already tracked — skip to avoid re-upload loop

            if path.is_dir():
                sync_create_folder(self.project, path.name, parent_uuid)
            else:
                sync_create_file(self.project, path, parent_uuid)
        except Exception as e:
            log.error(f"[Watcher:Sync] {e}")

    def _handle_delete(self, path: Path):
        """Finds the UUID of the deleted item and triggers the sync delete."""
        try:
            inv = get_local_inventory(self.project)
            name = path.name
            # Search both indices for the UUID
            for t in ("files", "folders"):
                for uid, meta in inv.get(t, {}).items():
                    if meta.get("name") == name:
                        sync_delete(self.project, uid)
                        return
        except Exception as e:
            log.error(f"[Watcher:Delete] {e}")

    def _is_hidden(self, path: Path) -> bool:
        """Skips system files, internal caches, and python metadata."""
        name = path.name
        return (name.startswith(".") or 
                "__pycache__" in str(path) or 
                ".inventory_cache" in name or 
                ".checkpoint" in name)

    def _get_parent_uuid(self, path: Path) -> str:
        """Walks the directory structure to resolve the parent UUID."""
        parent = path.parent
        if parent == self.proj_dir:
            return "root"
        
        try:
            rel_parts = parent.relative_to(self.proj_dir).parts
            current_parent = "root"
            for part in rel_parts:
                current_parent = _get_or_create_folder_uuid(self.project, part, current_parent)
            return current_parent
        except ValueError:
            return "root"

def start_project_watcher(project: str, stop_event: threading.Event):
    """Initializes and launches the event-driven watcher thread."""
    if project in _watchers:
        return
    watcher = _ProjectWatcher(project, stop_event)
    t = threading.Thread(
        target=watcher.run,
        daemon=True,
        name=f"Watcher-{project}",
    )
    t.start()
    _watchers[project] = (watcher, t)

def stop_project_watchers():
    global _watchers
    for proj, (watcher, thread) in _watchers.items():
        watcher.stop_event.set()
    _watchers.clear()
    log.info("[Watcher] All observers shutting down")


# ══════════════════════════════════════════════════════════════════════════════
# Janitor  (cleanup Google Drive + prune journal)
# ══════════════════════════════════════════════════════════════════════════════

def run_janitor(project: str):
    """
    Safe janitor: try to clean up, never crash.
    FIX 6: Fast-path skip if transfer index is empty or too large to process in one cycle.
    Process at most 500 entries per janitor run to prevent CPU spikes on large backlogs.
    """
    log.info(f"[Janitor] Running for project: {project}")
    try:
        # FIX 6a: Only pull transfer_data keys first; avoid pulling full payload
        # if there's nothing to do.
        transfer_data = _fb_get(transfer_path(project))
        if not transfer_data or not isinstance(transfer_data, dict):
            return

        service = None  # lazy-init Drive only if needed
        MAX_ENTRIES_PER_RUN = 500  # FIX 6b: Pagination cap — prevents 30k-entry freeze

        processed = 0
        for file_uuid, entry in list(transfer_data.items()):
            if processed >= MAX_ENTRIES_PER_RUN:
                log.debug(f"[Janitor] Capped at {MAX_ENTRIES_PER_RUN} entries this cycle.")
                break
            if not isinstance(entry, dict):
                continue
            try:
                _janitor_process_entry(project, file_uuid, entry, service)
                processed += 1
            except Exception as e:
                log.warning(f"[Janitor] Error processing {file_uuid}: {e}")
                # Never crash – just continue

    except Exception as e:
        log.warning(f"[Janitor] Outer error: {e}")

    # Prune journal
    try:
        _prune_journal(project)
    except Exception as e:
        log.warning(f"[Janitor] Prune error: {e}")


def _janitor_process_entry(project: str, file_uuid: str, entry: dict, service):
    """
    Process a single transfer entry in janitor.
    Implements Hard Consensus: Only deletes from Cloud RAM if every registered
    receiver has confirmed a successful download.
    Only the SENDER performs the physical deletion to prevent 404 race conditions.
    FIX: Minimum age guard prevents Janitor from pruning entries that active download
         threads are still using — root cause of Download:Abort storm in test logs.
    """
    status = entry.get("status", "")
    MIN_ENTRY_AGE_BEFORE_CLEANUP = 5 * 60  # Never clean entries younger than 5 minutes

    # Guard: Skip too-new entries — download threads may still be in-flight
    entry_age = _now_ts() - entry.get("started_at", _now_ts())
    if entry_age < MIN_ENTRY_AGE_BEFORE_CLEANUP:
        log.debug(f"[Janitor] Entry {file_uuid} is {int(entry_age)}s old — skipping (min age {MIN_ENTRY_AGE_BEFORE_CLEANUP}s).")
        return

    # 1. Check timeout for stuck transfers
    if status == "IN_PROGRESS":
        started = entry.get("started_at", 0)
        if _now_ts() - started > TRANSFER_TIMEOUT:
            log.warning(f"[Janitor] Transfer {file_uuid} timed out – marking FAILED")
            _fb_set(f"{transfer_path(project)}/{file_uuid}/status", "FAILED")
        return

    # 2. Only clean up if the upload was successful
    if status not in ("UPLOAD_COMPLETE",):
        return

    # 3. THE HARD CONSENSUS FIX: Check if all registered servers completed download
    # Get the list of all servers currently in the system
    registered_servers = list(LIVE_STATE.get("registered", []))
    sender_name = entry.get("sender", "")
    
    # Identify who SHOULD download this (everyone except the original sender)
    target_receivers = [srv for srv in registered_servers if srv != sender_name]
    
    # Get the actual progress reported in Firebase
    sync_progress = entry.get("sync_progress", {})

    # If no other servers are registered yet, we cannot have consensus
    if not target_receivers:
        log.debug(f"[Janitor] No receivers registered yet for {file_uuid}. Skipping cleanup.")
        return

    # Evaluate Consensus: Every target receiver must exist in sync_progress as "COMPLETED"
    all_done = True
    for srv in target_receivers:
        if sync_progress.get(srv) != "COMPLETED":
            all_done = False
            break

    # If any server is still PENDING or hasn't checked in, ABORT deletion
    if not all_done:
        log.debug(f"[Janitor] Consensus pending for {file_uuid}. Waiting for: "
                  f"{[s for s in target_receivers if sync_progress.get(s) != 'COMPLETED']}")
        return

    # 4. CONSENSUS REACHED -> Clean up Drive chunks
    # CRITICAL FIX (Issue #2): Only the original sender deletes the physical chunks to prevent 404 race conditions
    my_name = get_device_name()
    
    if sender_name == my_name:
        log.info(f"[Janitor] ALL servers confirmed for {file_uuid} – As Sender, cleaning Cloud RAM")
        
        if service is None:
            service = get_drive_service()

        if service:
            chunks_raw = entry.get("chunks", {})
            
            # Normalization to handle Firebase JSON Arrays vs Objects
            if isinstance(chunks_raw, list):
                chunks_iterable = [c for c in chunks_raw if c is not None]
            elif isinstance(chunks_raw, dict):
                chunks_iterable = list(chunks_raw.values())
            else:
                chunks_iterable = []

            for chunk_info in chunks_iterable:
                if isinstance(chunk_info, dict):
                    g_id = chunk_info.get("gdrive_id")
                    if g_id:
                        try:
                            drive_delete_file(service, g_id)
                        except Exception as e:
                            log.debug(f"[Janitor] Drive delete skip: {e}")
                            continue 

        # 5. Remove transfer entry from Firebase to clear the Control Bus
        try:
            _fb_delete(f"{transfer_path(project)}/{file_uuid}")
            log.info(f"[Janitor] Transfer index {file_uuid} pruned by Sender.")
        except Exception as e:
            log.error(f"[Janitor] Failed to delete Firebase node: {e}")
            
    else:
        # If I am just a receiver, I do nothing. I wait for the sender to delete the Firebase node.
        log.debug(f"[Janitor] Consensus reached for {file_uuid}, leaving cleanup to Sender ({sender_name})")

def _prune_journal(project: str):
    """Remove journal entries all known servers have processed."""
    all_servers = list(LIVE_STATE["registered"])
    if not all_servers:
        return

    # Find minimum checkpoint across all servers
    min_checkpoint = None
    for srv in all_servers:
        chk_path = f"ProjectSync/{project}/checkpoints/{srv}"
        chk = _fb_get(chk_path)
        if chk and isinstance(chk, str):
            if min_checkpoint is None or chk < min_checkpoint:
                min_checkpoint = chk

    if not min_checkpoint:
        return

    journal_data = _fb_get(journal_path(project))
    if not isinstance(journal_data, dict):
        return

    pruned = 0
    for gsid in list(journal_data.keys()):
        if gsid < min_checkpoint:
            try:
                _fb_delete(f"{journal_path(project)}/{gsid}")
                pruned += 1
            except Exception:
                pass

    if pruned:
        log.info(f"[Janitor] Pruned {pruned} journal entries for {project}")
import queue

# ══════════════════════════════════════════════════════════════════════════════
# Async Event Queues (Fixes Firebase Event Loop Congestion)
# ══════════════════════════════════════════════════════════════════════════════


# ══════════════════════════════════════════════════════════════════════════════
# Async Event Queues (Safe RAM Mirroring)
# ══════════════════════════════════════════════════════════════════════════════

_transfer_event_queue = queue.Queue()
def _transfer_queue_worker():
    """
    FIXED: Robust Sub-Path Mirroring.
    Handles nested updates (e.g., /uuid/chunks/0) to keep the signaling plane accurate.
    """
    log.debug("[TransferQueue] Worker thread started.")
    while True:
        try:
            project, evt_path, data = _transfer_event_queue.get()
            _ensure_project_state(project)
            
            with PROJECT_SYNC_LOCK:
                # CASE 1: Atomic Root Update (Full Snapshot)
                if evt_path == "/":
                    if isinstance(data, list):
                        PROJECT_SYNC_STATE[project]["transfer"] = {str(i): v for i, v in enumerate(data) if v is not None}
                    else:
                        PROJECT_SYNC_STATE[project]["transfer"] = data if data else {}
                
                # CASE 2: Nested Sub-Path Update (The Failure Point Fix)
                else:
                    parts = evt_path.lstrip("/").split("/")
                    file_uuid = parts[0]
                    
                    # 1. Ensure the base structure exists for this file
                    if file_uuid not in PROJECT_SYNC_STATE[project]["transfer"]:
                        PROJECT_SYNC_STATE[project]["transfer"][file_uuid] = {"chunks": {}, "sync_progress": {}}
                    
                    target = PROJECT_SYNC_STATE[project]["transfer"][file_uuid]
                    
                    # 2. Navigate and update the specific sub-key
                    if len(parts) == 1:
                        # Path was just /uuid -> Update the whole file object
                        if isinstance(data, dict):
                            PROJECT_SYNC_STATE[project]["transfer"][file_uuid].update(data)
                        else:
                            PROJECT_SYNC_STATE[project]["transfer"][file_uuid] = data
                    elif "chunks" in parts:
                        # Path was /uuid/chunks/0 -> Update specific chunk correctly
                        target.setdefault("chunks", {})[parts[-1]] = data
                    elif "sync_progress" in parts:
                        # Path was /uuid/sync_progress/hostname -> Update receiver progress
                        target.setdefault("sync_progress", {})[parts[-1]] = data
                    else:
                        # Update status, file_name, etc.
                        target[parts[1]] = data
            
            # Signal the GUI to refresh the Sync tab[cite: 11]
            _fire_gui_update() 
            _transfer_event_queue.task_done()
            
        except Exception as e:
            log.error(f"[TransferQueue] Critical Mirror Update Failed: {e}")
# Launch the processor once at boot[cite: 9, 10]
threading.Thread(target=_transfer_queue_worker, daemon=True, name="TransferQueueProcessor").start()


# ══════════════════════════════════════════════════════════════════════════════
# Firebase stream for ProjectSync (Journal + Transfer per project)
# ══════════════════════════════════════════════════════════════════════════════

def subscribe_project_streams(project: str, stop_event: threading.Event):
    """Subscribe to Journal and Transfer Firebase nodes for a project."""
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
    """Receiver: Chronologically unpacks Atomic Bundle root updates."""
    data, evt_path = event.data, getattr(event, "path", "/")
    if data is None: return

    # Case: Atomic Bundle (Root Update)
    if evt_path == "/":
        if isinstance(data, dict):
            # Sort by GSID key to maintain sync order
            for gsid, entry in sorted(data.items()):
                if isinstance(entry, dict):
                    _process_journal_logic(project, gsid, entry)
        return

    # Case: Incremental Entry
    gsid = evt_path.lstrip("/").split("/")[0]
    if gsid and isinstance(data, dict):
        _process_journal_logic(project, gsid, data)

def _process_journal_logic(project: str, gsid: str, entry: dict):
    """Internal helper for journal instruction safety."""
    if entry.get("origin") == get_device_name() or gsid <= get_checkpoint(project):
        return 
    try:
        _apply_journal_entry(project, gsid, entry)
        set_checkpoint(project, gsid)
        _fire_gui_update()
    except Exception as e:
        log.error(f"[Journal] Apply failed: {e}")

def _on_transfer_event(project: str, event):
    """
    Handle transfer index updates from Firebase stream and mirror them locally.[cite: 28, 29]
    REFACTORED: Offloads work to the _transfer_event_queue to prevent network congestion.[cite: 28, 29]
    """
    # Simply capture the raw event data and path[cite: 28, 29]
    data = event.data
    evt_path = getattr(event, "path", "/")
    
    # Instantly drop into the queue and release the Firebase thread[cite: 28, 29]
    _transfer_event_queue.put((project, evt_path, data))
# ══════════════════════════════════════════════════════════════════════════════
# Helpers
# ══════════════════════════════════════════════════════════════════════════════

def _now() -> str:
    return datetime.datetime.now().isoformat(timespec="seconds")

def _now_ts() -> int:
    return int(time.time())