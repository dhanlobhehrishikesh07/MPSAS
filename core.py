"""
core.py
───────
One Click Server – Phase 2 Business Logic

Phase 2 Changes vs Phase 1:
  • Removed: Offline_To_Change directory and all its logic
  • Removed: CSV-based change queue (record_change, apply_pending_changes)
  • Removed: import_file_to_project / import_folder_to_project (old logic)
  • Removed: transfer_server (portable copy/move server folder)
  • Removed: allowed_servers restriction (all servers are allowed everything)
  • Simplified register_project: just creates a folder with project name under Server/

  NEW – 3-Index Distributed Sync System:
  ─────────────────────────────────────
  • Inventory Index (Firebase + local JSON cache)
  • Journal Index (Firebase only, streamed to all servers)
  • Transfer Index (Firebase only, streamed to all servers)
  • File Watcher using watchdog OS events
  • Google Drive OAuth (user account, 15 GB) for chunk transfers

  ━━━ BUG FIXES IN THIS VERSION ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  FIX 1  RECEIVER UPLOAD LOOP (CRITICAL):
         Root cause: When receiver applied a CREATE from Firebase, it physically
         wrote the file to disk. The OS watcher fired a "Created" event on that
         file. The anti-loop check iterated inv[item_type].values() while another
         thread could be updating the dict → "dictionary changed size during
         iteration" RuntimeError → loop check threw, was caught, returned None
         (did NOT return early) → watcher called sync_create_file → receiver
         uploaded the sender's file back to Drive.
         Fix: Snapshot the inventory dict into a list before iterating so that
         concurrent modifications never cause an exception. Also added a dedicated
         _RECEIVER_WRITTEN lock to mark paths that are being written by the apply
         path, so the watcher can skip them without any dict iteration at all.

  FIX 2  "dictionary changed size during iteration" error:
         Same root cause as FIX 1. Hardened all inventory iteration sites to
         use list() snapshots. Added PROJECT_SYNC_LOCK around all reads of
         PROJECT_SYNC_STATE during transfer event processing.

  FIX 3  RECEIVER WATCHER FIRES ON APPLIED FILES (secondary loop source):
         When _apply_create_file writes the ghost shell and then a download
         thread fills it in, every chunk write fires an on_modified event.
         Fix: _RECEIVER_WRITTEN set tracks paths currently being downloaded.
         Watcher checks the set and skips; download thread removes from set
         when complete.

  FIX 4  HttpError 503 / RemoteDisconnected not caught as transient:
         The retry logic only checked for string "503" inside the error message,
         but googleapiclient raises HttpError with a numeric status attribute.
         Also http.client.RemoteDisconnected was not caught by the ssl branch.
         Fix: Catch HttpError by status code AND catch RemoteDisconnected directly.

  FIX 5  SAME-PC TESTING: Both instances share the same filesystem path.
         When running two instances in different folders on the same PC, both
         watchers watch their own Server/<project> directory. Files written by
         the receiver's apply path live in the receiver's Server folder, not the
         sender's — so the sender's watcher does NOT loop. The receiver's watcher
         does see the writes, fixed by FIX 1/3.

  FIX 6  Single-server mode skipping upload path:
         sync_create_file checked len(LIVE_STATE["registered"]) > 1 before
         uploading. But on first boot the registered list may be empty for a
         few seconds (stream not yet connected). Changed threshold to > 0 and
         added a fallback that still records the file in the local inventory
         even if Drive upload is skipped.

  FIX 7  _apply_move called sync_move which called write_journal_entry internally
         (it didn't, but it DID push to Firebase inventory), causing the receiver
         to re-broadcast the move to Firebase again creating duplicate journal
         entries. Fix: _apply_move now directly updates the local inventory
         without calling sync_move (which is the sender-side function).

  FIX 8  Janitor min-age guard uses _now_ts() as default for missing started_at:
         If started_at is missing from entry, expression evaluates to age=0,
         always skipped. Changed default to 0 so age = _now_ts() - 0 = always old.

  FIX 9  on_modified fires for .inventory_cache.json and .checkpoint writes,
         causing spurious re-uploads of those hidden files.
         _is_hidden already covers these — verified the check is correct, added
         temp file patterns (.tmp, ~) to be safe.

  ━━━ v8 — "NAME vs PATH/UUID" ROOT-CAUSE PASS ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  Every issue in this pass traced back to one pattern: something was
  identified by NAME instead of by full path, parent-scoped identity, or
  persistent UUID. Names collide across a real tree; paths and UUIDs don't.

  FIX (re-verified) — Issue 1, root snapshot blind-overwrite:
         _transfer_queue_worker's evt_path == "/" branch already does a
         per-UUID merge keyed by `_synced_at` instead of a flat replace, and
         never deletes a uuid just because a coalesced snapshot omits it.
         Confirmed correct — no change needed here in v8. Logging added so
         every accept/reject decision in the merge is now traceable.

  FIX 13 Issue 3 — nested duplicate-named folders collapsing:
         _get_or_create_folder_uuid's name+parent_id identity check was
         correct, but the check-then-create was NOT atomic — a TOCTOU race
         let two near-simultaneous resolutions of the same (name, parent_id)
         mint two different UUIDs for what should be one folder, orphaning
         one of them. Fixed by serializing the whole check-and-create behind
         a per-project lock. Also added a folder-reconciliation backstop
         (FIX 17) that recreates any folder Firebase knows about but this
         device is missing, keyed by UUID.

  FIX 14 Issue 4 — delete-by-name-only could delete the wrong item:
         _handle_delete matched on name alone and deleted the first hit in
         the whole inventory. With duplicate filenames across the tree this
         could delete an unrelated same-named file/folder elsewhere. Fixed
         to require both name AND parent_id (resolved via the same
         parent-chain resolution used everywhere else) before deleting.

  FIX 15 Issue 6 — hidden/compiled files excluded by design, now unwanted:
         _is_hidden relaxed, per explicit request, to stop excluding
         dotfiles/__pycache__/.pyc/.tmp/backup files. Only the app's own
         .inventory_cache / .checkpoint bookkeeping files stay excluded,
         since syncing those would make a receiver overwrite its own
         sync-state with the sender's. _is_receiver_path (loop prevention)
         is untouched and still runs independently.

  FIX 16 Issue 2 — in-flight tracking / silent inventory skip:
         The in-flight path_key guard (FIX 10) was already correct — it's
         keyed by full path, not basename. The remaining gap was the
         inventory-based skip in _trigger_sync: for FILES it matched on
         name+parent_id alone and returned silently, which could drop a
         genuinely new/changed file that happened to share a name+parent
         with something already tracked, with zero trace in the logs.
         Fixed: for files, only skip if on-disk size still matches the
         recorded size_bytes; otherwise fall through and sync it. Every
         skip/pass decision is now logged.

  FIX 17 Issue 3 backstop — folder reconciliation:
         run_reconciliation previously only checked Firebase's file
         inventory against local disk. It now also walks the folder
         inventory and recreates (via _apply_create_folder) any folder
         that's in Firebase but missing locally — keyed by folder_uuid, so
         it can never collide with a same-named folder elsewhere.

  ━━━ v8 LOGGING OVERHAUL ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  Every Firebase write (_fb_set/_fb_update/_fb_push/_fb_delete) now logs the
  exact path and a size-bounded preview of the payload. Every Drive chunk
  upload/download logs chunk index, size, gdrive id, hash prefix, elapsed
  time, and retry attempt number. The transfer-queue merge logs each
  accept/reject decision with the uuid and the two _synced_at values being
  compared. The watcher logs every create/skip/delete decision with the
  exact reason. Reconciliation logs every file/folder it inspects and why
  it decided to recover something. All of this goes to the existing
  debug_logger (file + GUI queue), so a full post-mortem of "what exactly
  happened to file X" is now possible by grepping the log for its uuid or
  name.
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

CPU_CORES     = psutil.cpu_count(logical=False) or 2
LOGICAL_CORES = psutil.cpu_count() or 4

DYNAMIC_MAX_LANES  = max(4, min(16, CPU_CORES * 2))
TRANSFER_SEMAPHORE = threading.Semaphore(DYNAMIC_MAX_LANES)

MIN_DELAY          = 0.05
MAX_DELAY          = 2.0
current_wait_delay = 0.5

velocity_lock  = threading.Lock()
_current_lanes = DYNAMIC_MAX_LANES
_lane_lock     = threading.Lock()

socket_counter = 0
socket_lock    = threading.Lock()
BATCH_LIMIT    = 200

_FIREBASE_META_KEYS = frozenset({
    "hostname", "registered", "registered_at", "status", "last_seen"
})

# ─── Live in-memory mirror ────────────────────────────────────────────────────
LIVE_STATE = {
    "registered": [],
    "online":     [],
    "offline":    [],
    "projects":   {},
}

PROJECT_SYNC_STATE: dict = {}
PROJECT_SYNC_LOCK  = threading.Lock()

def _ensure_project_state(project_name: str):
    with PROJECT_SYNC_LOCK:
        if project_name not in PROJECT_SYNC_STATE:
            PROJECT_SYNC_STATE[project_name] = {
                "inventory": {},
                "journal":   {},
                "transfer":  {},
            }

# ─── FIX 1/3: Receiver-written path tracker ───────────────────────────────────
# Paths currently being written by the apply/download path are registered here.
# The watcher checks this set and skips the file so it does NOT re-upload it.
_RECEIVER_WRITTEN: set[str] = set()
_RECEIVER_WRITTEN_LOCK = threading.Lock()

def _mark_receiver_path(path: Path):
    with _RECEIVER_WRITTEN_LOCK:
        _RECEIVER_WRITTEN.add(str(path).lower())

def _unmark_receiver_path(path: Path):
    with _RECEIVER_WRITTEN_LOCK:
        _RECEIVER_WRITTEN.discard(str(path).lower())

def _is_receiver_path(path: Path) -> bool:
    with _RECEIVER_WRITTEN_LOCK:
        return str(path).lower() in _RECEIVER_WRITTEN

# ─── FIX 10: Sender-side in-flight upload tracker ─────────────────────────────
# Root cause of the double-fire redundant upload bug: watchdog fires a
# `Created` event AND a `Modified` event for the same brand-new file almost
# simultaneously. sync_create_file()'s multi-server branch hands the file
# off to a background upload thread and returns immediately WITHOUT writing
# the new file into the local RAM inventory (that only happens once the
# background thread finishes and pushes to Firebase). So when the second
# event arrives a few milliseconds later, the "is this already tracked?"
# scan in _trigger_sync checks that same not-yet-updated inventory, finds
# nothing, and fires a second, fully independent upload of the same file.
#
# Fix: the instant _trigger_sync decides to start a new sync for a path, it
# marks that path as "in flight" here — synchronously, before any thread is
# spawned. Every later event for that same path (Created, Modified, or a
# duplicate Created) checks this set first and is skipped for free, with no
# dependency on inventory replication timing at all. The mark is cleared
# only once the upload actually finishes (success, partial failure, or
# exception) so a genuine later edit to the same path is not lost.
#
# Each entry also stores a timestamp so a stale mark (e.g. process crash
# mid-upload before a previous run) can never permanently block future
# syncs of that path — _reap_stale_sender_marks() is called from the
# Janitor cycle to clear anything older than _SENDER_UPLOAD_STALE_AFTER.
_SENDER_UPLOADING: dict[str, float] = {}
_SENDER_UPLOADING_LOCK = threading.Lock()
_SENDER_UPLOAD_STALE_AFTER = 20 * 60  # 20 minutes — matches download timeout

def _mark_sender_uploading(path_key: str):
    with _SENDER_UPLOADING_LOCK:
        _SENDER_UPLOADING[path_key] = time.time()

def _unmark_sender_uploading(path_key: str):
    with _SENDER_UPLOADING_LOCK:
        _SENDER_UPLOADING.pop(path_key, None)

def _is_sender_uploading(path_key: str) -> bool:
    with _SENDER_UPLOADING_LOCK:
        return path_key in _SENDER_UPLOADING

def _reap_stale_sender_marks():
    """Safety net: clears any in-flight mark older than 20 minutes so a
    crashed/aborted upload thread can never permanently block future
    syncs of that path. Called once per Janitor cycle."""
    now = time.time()
    with _SENDER_UPLOADING_LOCK:
        stale = [k for k, ts in _SENDER_UPLOADING.items()
                 if now - ts > _SENDER_UPLOAD_STALE_AFTER]
        for k in stale:
            _SENDER_UPLOADING.pop(k, None)
    if stale:
        log.warning(f"[Watcher] Reaped {len(stale)} stale in-flight upload mark(s).")

# ─── FIX 13 (v8): Per-project lock guarding folder-UUID resolution ───────────
# See _get_or_create_folder_uuid for the race this closes (Issue 3).
_FOLDER_RESOLUTION_LOCKS: dict[str, threading.Lock] = {}

# ─── Per-project file watchers ───────────────────────────────────────────────
_watchers: dict = {}

# ─── Thread-safe GUI callback ─────────────────────────────────────────────────
_gui_root     = None
_gui_callback = None

def set_gui_root(root):
    global _gui_root
    _gui_root = root

def set_gui_callback(cb):
    global _gui_callback
    _gui_callback = cb

_last_gui_update = 0.0
_gui_lock        = threading.Lock()

def _fire_gui_update():
    global _last_gui_update
    with _gui_lock:
        now = time.time()
        if now - _last_gui_update < 0.5:
            return
        if _gui_callback and _gui_root:
            try:
                _last_gui_update = now
                _gui_root.after(0, _gui_callback)
            except Exception:
                pass


def _get_system_headroom() -> float:
    try:
        cpu = psutil.cpu_percent(interval=None)
        mem = psutil.virtual_memory().percent
        score = 1.0 - max(cpu / 100.0, (mem - 60) / 40.0 if mem > 60 else 0)
        return max(0.0, min(1.0, score))
    except Exception:
        return 0.5


def _adjust_velocity(work_done: bool):
    global current_wait_delay
    headroom = _get_system_headroom()
    with velocity_lock:
        if work_done and headroom > 0.4:
            current_wait_delay = max(MIN_DELAY, current_wait_delay - 0.1)
        elif not work_done or headroom < 0.2:
            current_wait_delay = min(MAX_DELAY, current_wait_delay + 0.3)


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


# ─── v8 logging helper: bounded, safe preview of any payload ─────────────────
# Full payloads can be huge (chunk maps, whole inventories). Logging the raw
# object would flood the log file and hide the signal. This gives a fixed-
# size, human-readable summary: type, key count (for dicts/lists), and a
# truncated repr — enough to diagnose "what was actually written" without
# printing megabytes into server_debug.log on every burst.
_LOG_PREVIEW_MAX_CHARS = 300

def _preview(data) -> str:
    try:
        if isinstance(data, dict):
            keys = list(data.keys())
            key_preview = keys[:8]
            suffix = f" (+{len(keys)-8} more keys)" if len(keys) > 8 else ""
            return f"dict[{len(keys)}]: keys={key_preview}{suffix}"
        if isinstance(data, list):
            return f"list[{len(data)}]"
        s = repr(data)
        if len(s) > _LOG_PREVIEW_MAX_CHARS:
            return s[:_LOG_PREVIEW_MAX_CHARS] + f"...<truncated, {len(s)} chars total>"
        return s
    except Exception:
        return "<unprintable>"


def _fb_ref(path: str):
    if not _firebase_ready:
        log.debug(f"[Firebase] Not ready – skipping ref: {path}")
        return None
    try:
        from firebase_admin import db as rtdb
        return rtdb.reference(path)
    except Exception as e:
        log.error(f"[Firebase] _fb_ref({path}) failed: {e}", exc_info=True)

def _fb_set(path: str, data):
    ref = _fb_ref(path)
    if ref:
        t0 = time.time()
        try:
            ref.set(data)
            log.info(f"[Firebase:SET] path={path} payload={_preview(data)} "
                     f"elapsed={time.time()-t0:.3f}s")
        except Exception as e:
            log.error(f"[Firebase:SET] FAILED path={path} payload={_preview(data)} "
                      f"elapsed={time.time()-t0:.3f}s err={e}", exc_info=True)

def _fb_update(path: str, data: dict):
    ref = _fb_ref(path)
    if ref:
        t0 = time.time()
        try:
            ref.update(data)
            log.info(f"[Firebase:UPDATE] path={path} payload={_preview(data)} "
                     f"elapsed={time.time()-t0:.3f}s")
        except Exception as e:
            log.error(f"[Firebase:UPDATE] FAILED path={path} payload={_preview(data)} "
                      f"elapsed={time.time()-t0:.3f}s err={e}", exc_info=True)

def _fb_push(path: str, data: dict):
    ref = _fb_ref(path)
    if ref:
        t0 = time.time()
        try:
            ref.push(data)
            log.info(f"[Firebase:PUSH] path={path} payload={_preview(data)} "
                     f"elapsed={time.time()-t0:.3f}s")
        except Exception as e:
            log.error(f"[Firebase:PUSH] FAILED path={path} payload={_preview(data)} "
                      f"elapsed={time.time()-t0:.3f}s err={e}", exc_info=True)

def _fb_delete(path: str):
    ref = _fb_ref(path)
    if ref:
        t0 = time.time()
        try:
            ref.delete()
            log.info(f"[Firebase:DELETE] path={path} elapsed={time.time()-t0:.3f}s")
        except Exception as e:
            log.error(f"[Firebase:DELETE] FAILED path={path} "
                      f"elapsed={time.time()-t0:.3f}s err={e}", exc_info=True)

def _fb_get(path: str):
    ref = _fb_ref(path)
    if ref:
        t0 = time.time()
        try:
            result = ref.get()
            log.debug(f"[Firebase:GET] path={path} result={_preview(result)} "
                      f"elapsed={time.time()-t0:.3f}s")
            return result
        except Exception as e:
            log.error(f"[Firebase:GET] FAILED path={path} "
                      f"elapsed={time.time()-t0:.3f}s err={e}", exc_info=True)
    return None


# ══════════════════════════════════════════════════════════════════════════════
# Device identity
# ══════════════════════════════════════════════════════════════════════════════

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
# Realtime stream – Infrastructure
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


def stop_all_streams():
    global _active_listeners
    for listener in _active_listeners:
        try:
            listener.close()
        except Exception as e:
            log.error(f"Error closing listener: {e}")
    _active_listeners = []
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
        return f"Project '{project_name}' already exists."

    (SERVER_DIR / project_name).mkdir(parents=True, exist_ok=True)
    ids    = [v.get("id", 0) for v in LIVE_STATE["projects"].values() if isinstance(v, dict)]
    new_id = max(ids, default=0) + 1

    atomic_init = {
        f"Projects/{project_name}":              {"id": new_id, "created_at": _now(), "creator": get_device_name()},
        f"ProjectSync/{project_name}/inventory": {"files": {}, "folders": {}},
    }
    _fb_ref("/").update(atomic_init)
    return f"Project '{project_name}' created atomically."


def get_project_dir(project_name: str) -> Path:
    return SERVER_DIR / project_name


# ══════════════════════════════════════════════════════════════════════════════
# 3-Index System: Inventory, Journal, Transfer
# ══════════════════════════════════════════════════════════════════════════════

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

# RAM-first inventory cache
_inventory_ram:   dict[str, dict] = {}
_inventory_dirty: dict[str, bool] = {}

def _load_inventory_from_disk(project: str) -> dict:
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
    if project not in _inventory_ram:
        _inventory_ram[project] = _load_inventory_from_disk(project)
        _inventory_dirty[project] = False
    return _inventory_ram[project]

def save_local_inventory(project: str, inventory: dict):
    _inventory_ram[project] = inventory
    _inventory_dirty[project] = True
    p = local_inventory_path(project)
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        with INVENTORY_FILE_LOCK:
            p.write_text(json.dumps(inventory, separators=(",", ":")), encoding="utf-8")
        _inventory_dirty[project] = False
    except Exception as e:
        log.error(f"[Inventory] Disk flush failed (RAM is still current): {e}")

def add_to_inventory(project: str, item_uuid: str, item_type: str, metadata: dict):
    inv = get_local_inventory(project)
    inv.setdefault("files", {})
    inv.setdefault("folders", {})
    inv[item_type][item_uuid] = metadata
    save_local_inventory(project, inv)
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
    inv = get_local_inventory(project)
    return _uuid_to_local_path_from_inv(project, item_uuid, inv)


def _uuid_to_local_path_from_inv(project: str, item_uuid: str, inv: dict) -> Path | None:
    item = inv.get("files", {}).get(item_uuid) or inv.get("folders", {}).get(item_uuid)
    if not item:
        return None
    parts   = [item.get("name", "")]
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


def find_children_uuids(project: str, folder_uuid: str) -> list:
    inv    = get_local_inventory(project)
    result = []
    # FIX 2: snapshot both dicts before iterating to avoid "dict changed size" error
    all_items = list({**inv.get("files", {}), **inv.get("folders", {})}.items())
    for uid, meta in all_items:
        if meta.get("parent_id") == folder_uuid:
            result.append(uid)
    return result


def uuid_to_local_path_from_meta(project: str, item_uuid: str, meta: dict) -> Path | None:
    inv   = get_local_inventory(project)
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


# ── Journal ───────────────────────────────────────────────────────────────────

_gsid_lock = threading.Lock()

_checkpoint_ram:        dict[str, str]   = {}
_checkpoint_counter:    dict[str, int]   = {}
_checkpoint_last_flush: dict[str, float] = {}
_checkpoint_dirty:      dict[str, bool]  = {}

def _next_gsid(project: str) -> str:
    ts = int(time.time() * 1000)
    return f"{ts:016d}_{uuid.uuid4().hex[:8]}"


def write_journal_entry(project: str, action: str, item_uuid: str, meta: dict) -> str:
    gsid  = _next_gsid(project)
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
    if project not in _checkpoint_ram:
        try:
            p = SERVER_DIR / project / ".checkpoint"
            _checkpoint_ram[project] = p.read_text().strip() if p.exists() else ""
        except Exception:
            _checkpoint_ram[project] = ""
    return _checkpoint_ram[project]


def set_checkpoint(project: str, gsid: str):
    _checkpoint_ram[project] = gsid
    _checkpoint_counter[project] = _checkpoint_counter.get(project, 0) + 1
    _checkpoint_dirty[project]   = True

    now        = time.monotonic()
    count      = _checkpoint_counter[project]
    last_flush = _checkpoint_last_flush.get(project, 0.0)

    if count >= 50 or (now - last_flush) >= 2.0:
        _flush_checkpoint(project)


def _flush_checkpoint(project: str):
    gsid = _checkpoint_ram.get(project, "")
    try:
        p = SERVER_DIR / project / ".checkpoint"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(gsid)
        _checkpoint_counter[project]    = 0
        _checkpoint_last_flush[project] = time.monotonic()
        _checkpoint_dirty[project]      = False
    except Exception as e:
        log.error(f"[Journal] Checkpoint flush failed for {project}: {e}")


# ── Transfer Index ────────────────────────────────────────────────────────────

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
        "_synced_at":    time.time(),        # <-- ADDED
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
        "_synced_at":  time.time(),          # <-- ADDED
    })

def mark_transfer_server_done(project: str, file_uuid: str, server_name: str):
    _fb_set(
        f"{transfer_path(project)}/{file_uuid}/sync_progress/{server_name}",
        "COMPLETED"
    )
    _fb_set(f"{transfer_path(project)}/{file_uuid}/_synced_at", time.time())   # <-- ADDED

# ══════════════════════════════════════════════════════════════════════════════
# Google Drive OAuth + Upload/Download
# ══════════════════════════════════════════════════════════════════════════════

def get_drive_service():
    try:
        from google_auth_oauthlib.flow import InstalledAppFlow
        from google.auth.transport.requests import Request
        from google.oauth2.credentials import Credentials
        from googleapiclient.discovery import build

        SCOPES = ["https://www.googleapis.com/auth/drive.file"]
        creds  = None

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
                flow  = InstalledAppFlow.from_client_secrets_file(str(CLIENT_SECRETS), SCOPES)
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
    """Upload a single chunk to Google Drive.
    FIX 4: Catches HttpError by .status_code (not string), and catches
    http.client.RemoteDisconnected which was the root cause of the 03:35:26
    traceback in the sender log.
    """
    from googleapiclient.http import MediaIoBaseUpload
    from googleapiclient.errors import HttpError
    import io
    import ssl
    import http.client

    MAX_RETRIES = 3
    TRANSIENT_HTTP_CODES = {429, 500, 502, 503, 504}

    for attempt in range(MAX_RETRIES):
        try:
            media    = MediaIoBaseUpload(io.BytesIO(chunk_data),
                                         mimetype="application/octet-stream",
                                         chunksize=-1, resumable=False)
            meta     = {"name": chunk_name, "parents": [DRIVE_FOLDER_ID]}
            f        = service.files().create(body=meta, media_body=media, fields="id").execute()
            gdrive_id = f.get("id")
            log.debug(f"[Drive] Uploaded chunk {chunk_name} → {gdrive_id}")
            return gdrive_id

        except ssl.SSLError as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:SSL] Upload SSL error ({chunk_name}) attempt {attempt+1}/{MAX_RETRIES}. "
                        f"Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive] Upload SSL failed after retries ({chunk_name}): {e}")
                return None

        # FIX 4: Catch RemoteDisconnected directly (was unhandled before)
        except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError) as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:Disconnect] Upload connection dropped ({chunk_name}) "
                        f"attempt {attempt+1}/{MAX_RETRIES}: {type(e).__name__}. Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive] Upload connection failed after retries ({chunk_name}): {e}")
                return None

        # FIX 4: Check HttpError by numeric status code, not string comparison
        except HttpError as e:
            if e.status_code in TRANSIENT_HTTP_CODES:
                wait = 2 ** attempt
                log.warning(f"[Drive:HTTP{e.status_code}] Upload transient error ({chunk_name}) "
                             f"attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(wait)
                else:
                    log.error(f"[Drive] Upload HTTP {e.status_code} failed after retries ({chunk_name}): {e}")
                    return None
            else:
                log.error(f"[Drive] Upload non-retryable HTTP error ({chunk_name}): {e}", exc_info=True)
                return None

        except Exception as e:
            err_str = str(e)
            if any(x in err_str for x in ("EOF", "timed out")):
                wait = 2 ** attempt
                log.warning(f"[Drive:Transient] Upload transient error ({chunk_name}) "
                             f"attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(wait)
                    continue
            log.error(f"[Drive] Upload failed ({chunk_name}): {e}", exc_info=True)
            return None

    return None


def drive_download_chunk(service, gdrive_id: str) -> bytes | None:
    """Download a chunk with SSL retry and existence detection.
    FIX 4: Same HttpError-by-status and RemoteDisconnected fixes applied.
    """
    from googleapiclient.http import MediaIoBaseDownload
    from googleapiclient.errors import HttpError
    import io
    import ssl
    import http.client

    MAX_RETRIES = 3

    for attempt in range(MAX_RETRIES):
        try:
            req  = service.files().get_media(fileId=gdrive_id, acknowledgeAbuse=True)
            buf  = io.BytesIO()
            dl   = MediaIoBaseDownload(buf, req)
            done = False
            while not done:
                status, done = dl.next_chunk()
                if status:
                    log.debug(f"[Drive:Internal] Chunk DL Progress: {int(status.progress() * 100)}%")
            return buf.getvalue()

        except ssl.SSLError as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:SSL] Download SSL error {gdrive_id} attempt {attempt+1}/{MAX_RETRIES}. "
                        f"Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive:SSL] Download failed after retries: {e}")
                return None

        except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError) as e:
            wait = 2 ** attempt
            log.warning(f"[Drive:Disconnect] Download connection dropped {gdrive_id} "
                        f"attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait)
            else:
                log.error(f"[Drive] Download connection failed after retries: {e}")
                return None

        except HttpError as e:
            if e.status_code == 404:
                log.warning(f"[Drive:404] {gdrive_id} not found — Janitor may have cleaned it up.")
                return None
            if e.status_code in {429, 500, 502, 503, 504}:
                wait = 2 ** attempt
                log.warning(f"[Drive:HTTP{e.status_code}] Download transient error {gdrive_id} "
                             f"attempt {attempt+1}/{MAX_RETRIES}. Retrying in {wait}s...")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(wait)
            else:
                log.error(f"[Drive:API_Error] Download HTTP {e.status_code}: {e}")
                return None

        except Exception as e:
            err_str = str(e)
            if any(x in err_str for x in ("EOF", "timed out")):
                wait = 2 ** attempt
                log.warning(f"[Drive:Transient] Download transient error attempt {attempt+1}/{MAX_RETRIES}. "
                             f"Retrying in {wait}s...")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(wait)
                    continue
            log.error(f"[Drive:API_Error] Connection or Permission issue: {e}")
            return None

    return None


def drive_delete_file(service, gdrive_id: str):
    try:
        service.files().delete(fileId=gdrive_id).execute()
        log.debug(f"[Drive] Deleted gdrive file: {gdrive_id}")
    except Exception as e:
        log.warning(f"[Drive] Delete failed ({gdrive_id}): {e}")


# ══════════════════════════════════════════════════════════════════════════════
# File Sync Operations (sender-side)
# ══════════════════════════════════════════════════════════════════════════════

def _sha256(path: Path) -> str:
    headroom = _get_system_headroom()
    if headroom < 0.15:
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
    """
    FIX 13 (v8) — Issue 3: nested duplicate-named folders collapsing.
    Root cause: this was a classic check-then-act (TOCTOU) race. Two
    near-simultaneous calls resolving the SAME (project, parent_id,
    folder_name) — e.g. two files landing in a newly-created nested
    "eco/.vscode" folder within the same burst — could both find no
    existing match, and both mint a brand-new UUID for what should be
    a single folder. Whichever UUID lost the race never gets referenced
    again, so its folder-create event/inventory entry is orphaned and
    the receiver never materializes it — files whose parent points at
    the orphaned UUID silently vanish on the receiving end.

    Fix: serialize the whole check-and-create critical section behind a
    per-project lock, so "does this (name, parent_id) already exist?"
    and "create it if not" happen as one atomic step. The identity key
    itself (name + parent_id, i.e. the full parent chain) was already
    correct — the bug was the lack of atomicity around it, not the key.
    """
    lock = _FOLDER_RESOLUTION_LOCKS.setdefault(project, threading.Lock())
    with lock:
        inv = get_local_inventory(project)
        # FIX 2: snapshot before iterating
        for uid, meta in list(inv.get("folders", {}).items()):
            if meta.get("name") == folder_name and meta.get("parent_id") == parent_id:
                log.debug(f"[FolderResolve] HIT  name='{folder_name}' parent={parent_id} "
                          f"-> existing uuid={uid} (project={project})")
                return uid
        new_uuid = str(uuid.uuid4())
        meta = {
            "name":        folder_name,
            "parent_id":   parent_id,
            "created_at":  _now_ts(),
            "modified_at": _now_ts(),
        }
        log.info(f"[FolderResolve] MISS name='{folder_name}' parent={parent_id} "
                 f"-> minting new uuid={new_uuid} (project={project})")
        add_to_inventory(project, new_uuid, "folders", meta)
        return new_uuid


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

    if not local_path.exists() or not local_path.is_file():
        log.warning(f"[Sync:CREATE] File not found: {local_path}")
        _unmark_sender_uploading(path_key)
        return ""

    file_uuid    = str(uuid.uuid4())
    file_size    = local_path.stat().st_size
    total_chunks = max(1, (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE)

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
        # FIX 10: _upload_file_chunks now owns clearing the in-flight mark
        # (in its own try/finally) once the upload actually completes.
        threading.Thread(
            target=_upload_file_chunks,
            args=(project, file_uuid, local_path, total_chunks, meta, path_key),
            daemon=True, name=f"Upload-{file_uuid[:8]}"
        ).start()
    else:
        try:
            meta["checksum"] = _sha256(local_path)
            add_to_inventory(project, file_uuid, "files", meta)
        finally:
            _unmark_sender_uploading(path_key)

    return file_uuid


from concurrent.futures import ThreadPoolExecutor, as_completed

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
    """
    if path_key is None:
        path_key = str(local_path).lower()

    log.section(f"PARALLEL UPLOAD: {local_path.name}")

    try:
        chunk_payload: dict = {}

        def upload_worker(idx):
            worker_service = get_drive_service()
            if not worker_service:
                return idx, None
            try:
                with open(local_path, "rb") as f_chunk:
                    f_chunk.seek(idx * CHUNK_SIZE)
                    chunk_data = f_chunk.read(CHUNK_SIZE)
                c_hash = hashlib.sha256(chunk_data).hexdigest()
                g_id   = drive_upload_chunk(worker_service, chunk_data, f"{file_uuid}_{idx}")
                if g_id:
                    return idx, {"gdrive_id": g_id, "status": "READY",
                                 "hash": c_hash, "uploaded_at": _now_ts()}
                else:
                    log.warning(f"[Upload] Chunk {idx} permanently failed for "
                                f"{local_path.name} — skipping chunk.")
                    return idx, None
            except Exception as e:
                log.error(f"[Upload:Chunk-{idx}] Exception: {e}")
                return idx, None

        with TRANSFER_SEMAPHORE:
            with ThreadPoolExecutor(max_workers=5) as executor:
                futures = [executor.submit(upload_worker, i) for i in range(total_chunks)]
                for future in as_completed(futures):
                    idx, result = future.result()
                    if result:
                        chunk_payload[str(idx)] = result

            if len(chunk_payload) < max(1, total_chunks * 0.5):
                log.error(f"[Upload] Too many chunks failed ({len(chunk_payload)}/{total_chunks}) "
                          f"for {local_path.name}. Aborting.")
                return

            file_meta["checksum"] = _sha256(local_path)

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
                        "_synced_at":    time.time(),          # <-- ADDED
                    },
                }
                _fb_ref("/").update(atomic_bundle)

                inv = get_local_inventory(project)
                inv.setdefault("files", {})[file_uuid] = file_meta
                save_local_inventory(project, inv)
                log.info(f"[Upload] ATOMIC SUCCESS: {local_path.name} (Parallel)")
            except Exception as e:
                log.error(f"[Upload] Atomic push failed: {e}")
    finally:
        # FIX 10: Always clear the in-flight mark, on every exit path, so the
        # watcher can process genuine future events for this path again.
        _unmark_sender_uploading(path_key)


def sync_create_folder(project: str, folder_name: str, parent_uuid: str = "root") -> str:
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
    return folder_uuid


def sync_copy(project: str, item_uuid: str, new_parent_uuid: str) -> str:
    src_item = get_inventory_item(project, item_uuid)
    if not src_item:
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

    src_path  = uuid_to_local_path(project, item_uuid)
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
    inv       = get_local_inventory(project)
    item_type = "files" if item_uuid in inv.get("files", {}) else "folders"
    if item_uuid not in inv.get(item_type, {}):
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
    inv[item_type][item_uuid]["parent_id"] = new_parent_uuid
    save_local_inventory(project, inv)


def sync_delete(project: str, item_uuid: str):
    inv       = get_local_inventory(project)
    is_folder = item_uuid in inv.get("folders", {})
    delete_payload: dict = {}

    if is_folder:
        all_to_delete = _collect_recursive_uuids(project, item_uuid)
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


def _collect_recursive_uuids(project: str, parent_uuid: str) -> list:
    result   = [parent_uuid]
    children = find_children_uuids(project, parent_uuid)
    for child in children:
        result.extend(_collect_recursive_uuids(project, child))
    return result


# ══════════════════════════════════════════════════════════════════════════════
# Journal Replay  (for servers that come back online)
# ══════════════════════════════════════════════════════════════════════════════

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


def _apply_create_folder(project: str, folder_uuid: str, meta: dict):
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
            return False
        _APPLYING_UUIDS.add(file_uuid)
        return True

def _finish_apply(file_uuid: str):
    with _APPLYING_UUIDS_LOCK:
        _APPLYING_UUIDS.discard(file_uuid)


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
    current_inv  = get_local_inventory(project)

    existing_meta = current_inv.get("files", {}).get(file_uuid)
    if existing_meta and gsid < get_checkpoint(project):
        log.debug(f"[Apply:Skip] Older GSID received for {file_uuid}. Ignoring.")
        return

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
    except Exception as e:
        log.error(f"[Apply:Ghost] Shell failed: {e}")
        _unmark_receiver_path(local_path)
        return False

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

    try:
        while downloaded_count < total_chunks:
            if time.time() - start_time > MAX_DOWNLOAD_WAIT:
                log.warning(f"[Download:Timeout] {local_path.name} gave up after 20 min "
                            f"({downloaded_count}/{total_chunks} chunks).")
                return

            ready_to_download = []

            with PROJECT_SYNC_LOCK:
                transfer_root = PROJECT_SYNC_STATE.get(project, {}).get("transfer", {})

                if file_uuid not in transfer_root:
                    if downloaded_count >= total_chunks:
                        break
                    log.warning(f"[Download:Abort] Entry for {file_uuid} gone before completion "
                                f"({downloaded_count}/{total_chunks} chunks). Janitor was too fast.")
                    return

                entry     = transfer_root.get(file_uuid, {})
                chunk_map = entry.get("chunks", {})

                if isinstance(chunk_map, list):
                    chunk_map = {str(i): v for i, v in enumerate(chunk_map) if v is not None}

                for idx_str, info in list(chunk_map.items()):
                    idx = int(idx_str)
                    if idx not in processed_indices and info.get("status") == "READY":
                        ready_to_download.append((idx, info.get("gdrive_id"), info.get("hash")))

            if ready_to_download:
                def download_worker(idx, g_id, c_hash):
                    dl_service = get_drive_service()
                    if not dl_service:
                        return None
                    chunk_bytes = drive_download_chunk(dl_service, g_id)
                    if not chunk_bytes:
                        return None
                    actual_c_hash = hashlib.sha256(chunk_bytes).hexdigest()
                    if actual_c_hash != c_hash:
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


def _apply_move(project: str, item_uuid: str, meta: dict):
    """
    FIX 7: Apply MOVE locally without calling sync_move.
    sync_move is the sender-side function — it also pushes to Firebase,
    which would cause duplicate journal entries when called from the receiver.
    Instead, update inventory in RAM directly and do the local os.rename.
    """
    old_path = uuid_to_local_path(project, item_uuid)

    # Update inventory locally (no Firebase push)
    inv       = get_local_inventory(project)
    item_type = "files" if item_uuid in inv.get("files", {}) else "folders"
    if item_uuid in inv.get(item_type, {}):
        inv[item_type][item_uuid]["parent_id"] = meta.get("new_parent_uuid", "root")
        save_local_inventory(project, inv)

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
            log.error(f"[Apply:MOVE] {e}")
        finally:
            threading.Timer(2.0, _unmark_receiver_path, args=(old_path,)).start()
            threading.Timer(2.0, _unmark_receiver_path, args=(new_path,)).start()


def _apply_copy(project: str, item_uuid: str, meta: dict):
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
            log.error(f"[Apply:COPY] {e}")
        finally:
            threading.Timer(2.0, _unmark_receiver_path, args=(new_path,)).start()


def _apply_delete(project: str, item_uuid: str, meta: dict):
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
            log.error(f"[Apply:DELETE] {e}")
        # No unmark needed — path is gone

    if is_recursive:
        all_uuids = _collect_recursive_uuids(project, item_uuid)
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


# ══════════════════════════════════════════════════════════════════════════════
# File Watcher
# ══════════════════════════════════════════════════════════════════════════════

class _ProjectWatcher(FileSystemEventHandler):
    """
    OS-event-driven watcher.
    FIX 1: _trigger_sync now snapshots the inventory before iterating so that
    concurrent modifications from download threads never cause RuntimeError
    "dictionary changed size during iteration".

    FIX 3: Checks _RECEIVER_WRITTEN before any processing so files being
    written by the apply/download path are silently skipped and NOT re-uploaded.
    """

    def __init__(self, project: str, stop_event: threading.Event):
        self.project   = project
        self.stop_event = stop_event
        self.observer  = Observer()
        self.proj_dir  = SERVER_DIR / project

    def run(self):
        log.info(f"[Watcher] OS-Event hooks active for: {self.project}")
        try:
            self.observer.schedule(self, str(self.proj_dir), recursive=True)
            self.observer.start()
            while not self.stop_event.is_set():
                self.stop_event.wait(1.0)
            self.observer.stop()
            self.observer.join()
        except Exception as e:
            log.error(f"[Watcher:{self.project}] Runtime error: {e}", exc_info=True)
        log.info(f"[Watcher] Stopped for project: {self.project}")

    def on_created(self, event):
        path = Path(event.src_path)
        if self._is_hidden(path):
            return
        # FIX 3: skip receiver-written paths
        if _is_receiver_path(path):
            log.debug(f"[Watcher] Skipping receiver-written: {path.name}")
            return
        log.info(f"[Watcher] OS_EVENT: Created -> {path.name}")
        self._trigger_sync(path)

    def on_modified(self, event):
        if event.is_directory:
            return
        path = Path(event.src_path)
        if self._is_hidden(path):
            return
        # FIX 3: skip receiver-written paths
        if _is_receiver_path(path):
            log.debug(f"[Watcher] Skipping receiver-written (modified): {path.name}")
            return
        log.info(f"[Watcher] OS_EVENT: Modified -> {path.name}")
        self._trigger_sync(path)

    def on_deleted(self, event):
        path = Path(event.src_path)
        if self._is_hidden(path):
            return
        if _is_receiver_path(path):
            log.debug(f"[Watcher] Skipping receiver-written (deleted): {path.name}")
            return
        log.info(f"[Watcher] OS_EVENT: Deleted -> {path.name}")
        self._handle_delete(path)

    def _trigger_sync(self, path: Path):
        # FIX 10: in-flight guard closes the double-fire redundant-upload bug.
        # watchdog fires Created AND Modified for the same brand-new file
        # almost simultaneously; the inventory-based check below can't catch
        # the second event because the local inventory isn't updated until
        # the (possibly slow, network-bound) upload finishes. This check has
        # no such lag — it's a synchronous, in-memory flag set the instant
        # the first event starts a sync for this path.
        path_key = str(path).lower()
        if _is_sender_uploading(path_key):
            log.debug(f"[Watcher] Skipping duplicate event for in-flight upload: {path.name}")
            return

        try:
            inv         = get_local_inventory(self.project)
            parent_uuid = self._get_parent_uuid(path)

            # FIX 16 (v8) — Issue 2: the old check matched purely on
            # name + parent_id and returned silently. That's correct for
            # folders (no content to compare), but for FILES it meant a
            # genuinely different/updated file that happened to land on
            # a name+parent combo already in the inventory was silently
            # treated as "already handled" and dropped on the floor —
            # with no log line, which is exactly why it disappeared
            # without a trace during testing.
            #
            # Fix: for files, only skip if the on-disk size still matches
            # what's recorded in inventory (i.e. it's truly the same,
            # unchanged file re-firing a duplicate watchdog event). If the
            # size differs, this is real new/changed content — do NOT
            # skip; fall through and let it be synced. Every decision now
            # logs, so a future disappearance is traceable instead of
            # silent.
            #
            # FIX 1: snapshot both dicts as a list before iterating so that
            # concurrent dict modifications never raise RuntimeError.
            if self._already_tracked(inv, path, parent_uuid):
                return

            # FIX 10: mark BEFORE doing anything else — synchronous, so the
            # very next event for this path (even microseconds later) sees it.
            _mark_sender_uploading(path_key)

            if path.is_dir():
                try:
                    sync_create_folder(self.project, path.name, parent_uuid)
                finally:
                    # sync_create_folder is fully synchronous — safe to
                    # clear the mark as soon as it returns.
                    _unmark_sender_uploading(path_key)
            else:
                # sync_create_file clears the mark itself: immediately for
                # the single-server branch, or once the background upload
                # thread finishes for the multi-server branch.
                sync_create_file(self.project, path, parent_uuid, path_key=path_key)
        except Exception as e:
            _unmark_sender_uploading(path_key)
            log.error(f"[Watcher:Sync] {e}")

    def _already_tracked(self, inv: dict, path: Path, parent_uuid: str) -> bool:
        """
        FIX 16 (v8) — Issue 2 helper. Returns True only if this path should
        be skipped as a genuine duplicate of something already tracked.

        - folders: name+parent_id match is sufficient (folders have no
          content to compare), matches old behavior, but now logs.
        - files: name+parent_id match is only a *candidate*. We additionally
          compare on-disk size against the recorded size_bytes. If they
          match, this is truly the same unchanged file re-firing a duplicate
          watchdog event -> skip. If they differ, this is new/changed
          content masquerading under a reused name+parent -> do NOT skip.
        """
        for item_type in ("files", "folders"):
            for meta in list(inv.get(item_type, {}).values()):
                if not (meta.get("name") == path.name and
                        meta.get("parent_id") == parent_uuid):
                    continue

                if item_type == "folders":
                    log.debug(f"[Watcher] Skip (already tracked folder): "
                              f"'{path.name}' parent_id={parent_uuid}")
                    return True

                # item_type == "files": verify signature before skipping
                try:
                    on_disk_size = path.stat().st_size if path.exists() else None
                except Exception:
                    on_disk_size = None
                recorded_size = meta.get("size_bytes")

                if on_disk_size is not None and recorded_size is not None \
                        and on_disk_size == recorded_size:
                    log.debug(
                        f"[Watcher] Skip (already tracked, size matches): "
                        f"'{path.name}' parent_id={parent_uuid} size={on_disk_size}"
                    )
                    return True

                log.info(
                    f"[Watcher] '{path.name}' matches an existing name+parent "
                    f"entry but size differs (on-disk={on_disk_size}, "
                    f"recorded={recorded_size}) — treating as new/changed "
                    f"content, NOT skipping."
                )
                return False
        return False

    def _handle_delete(self, path: Path):
        """
        FIX 14 (v8) — Issue 4: delete-by-name-only could delete the wrong
        item. With duplicate filenames scattered across the tree (e.g.
        "clients.txt" existing under several different folders), matching
        on name alone and deleting the first hit found deletes whichever
        entry happens to iterate first — not necessarily the one that was
        actually removed on disk.

        Fix: resolve the deleted path's actual parent UUID first (via the
        same parent-chain resolution the create/upload path uses) and
        require BOTH name and parent_id to match before calling
        sync_delete. This is the same identity key (name + parent_id)
        used everywhere else in the pipeline, so a file only gets deleted
        if it's genuinely the same file, not a same-named lookalike
        elsewhere in the tree.
        """
        try:
            inv         = get_local_inventory(self.project)
            name        = path.name
            parent_uuid = self._get_parent_uuid(path)
            log.debug(f"[Watcher:Delete] Resolving delete for '{name}' "
                      f"parent_id={parent_uuid} (project={self.project})")
            # FIX 2: snapshot before iterating
            for t in ("files", "folders"):
                for uid, meta in list(inv.get(t, {}).items()):
                    if meta.get("name") == name and meta.get("parent_id") == parent_uuid:
                        log.info(f"[Watcher:Delete] MATCH '{name}' parent_id={parent_uuid} "
                                 f"-> uuid={uid} ({t[:-1]}). Issuing sync_delete.")
                        sync_delete(self.project, uid)
                        return
            log.warning(
                f"[Watcher:Delete] No inventory match for '{name}' under "
                f"parent_id={parent_uuid} — nothing deleted remotely."
            )
        except Exception as e:
            log.error(f"[Watcher:Delete] {e}", exc_info=True)

    def _is_hidden(self, path: Path) -> bool:
        """
        FIX 15 (v8) — Issue 6: relaxed by explicit request to detect
        everything (dotfiles, .vscode, __pycache__, .pyc, .tmp, backup
        files, etc.). Only the app's OWN internal bookkeeping files stay
        excluded, because syncing those would make the receiver overwrite
        its own local sync-state with the sender's — a correctness hazard,
        not a style choice.

        Important: this is unrelated to _is_receiver_path() (sync-loop
        prevention) — that check still runs independently in on_created/
        on_modified/on_deleted and must NOT be removed, or the receiver's
        own applied writes would loop back into re-uploads.
        """
        name = path.name
        return (
            ".inventory_cache" in name
            or ".checkpoint" in name
        )

    def _get_parent_uuid(self, path: Path) -> str:
        parent = path.parent
        if parent == self.proj_dir:
            return "root"
        try:
            rel_parts    = parent.relative_to(self.proj_dir).parts
            current_parent = "root"
            for part in rel_parts:
                current_parent = _get_or_create_folder_uuid(
                    self.project, part, current_parent
                )
            return current_parent
        except ValueError:
            return "root"


def start_project_watcher(project: str, stop_event: threading.Event):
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
# Janitor
# ══════════════════════════════════════════════════════════════════════════════

# ══════════════════════════════════════════════════════════════════════════════
# FIX 12: Reconciliation — catches "truly missing" files
# ══════════════════════════════════════════════════════════════════════════════
# The journal/watcher/janitor pipeline is entirely event-driven: it reacts to
# things it was told happened. If a CREATE's journal/transfer entry was ever
# lost or never written in the first place — a dropped Firebase write, a
# crash between steps of an atomic bundle, a device going offline mid-upload
# — nothing in the reactive pipeline ever notices, because nothing ever
# fires an event for it. That's exactly the audit's "truly missing" column.
# This pass periodically re-checks ground truth directly: does everything
# Firebase's inventory says should exist actually exist on this disk, with
# matching bytes? Anything that doesn't gets a fresh, bounded re-apply.

_RECONCILE_LAST_RUN: dict[str, float] = {}
RECONCILE_INTERVAL = 10 * 60          # run at most every 10 minutes per project
MAX_RECONCILE_PER_RUN = 500           # cap Firebase reads/local hashing per cycle

# ── FIX 12b: mtime/size skip cache ──────────────────────────────────────────
# Re-hashing every already-synced file on every cycle, forever, is the one
# recurring cost of the reconciliation pass. Most of those files never
# changed since the last time we verified them, so the hash is guaranteed to
# come back identical — it's wasted disk I/O and CPU. This cache remembers,
# per (project, file_uuid), the (mtime, size) pair the file had the last time
# its hash was confirmed to match Firebase. On the next cycle, if the file's
# current (mtime, size) still matches what's cached, we already know the
# content hasn't changed — the hash would be identical — so we skip hashing
# it entirely and treat it as verified. Only a file whose mtime or size has
# actually moved (a real edit, a restore, a touch) pays the hash cost again.
# This is in-memory and per-process: a fresh process starts with an empty
# cache and simply re-verifies everything once, same as today, before
# settling back into near-zero-cost cycles.
_RECONCILE_VERIFIED: dict[str, dict[str, tuple]] = {}

def _reconcile_cache_get(project: str, file_uuid: str):
    return _RECONCILE_VERIFIED.get(project, {}).get(file_uuid)

def _reconcile_cache_set(project: str, file_uuid: str, mtime: float, size: int):
    _RECONCILE_VERIFIED.setdefault(project, {})[file_uuid] = (mtime, size)

def _reconcile_cache_clear(project: str, file_uuid: str):
    _RECONCILE_VERIFIED.get(project, {}).pop(file_uuid, None)

def run_reconciliation(project: str):
    """
    Compares the authoritative Firebase inventory for `project` against what
    actually exists on local disk (inventory record present? file present?
    hash matches?), independent of the journal/watcher event pipeline.
    Self-throttled to RECONCILE_INTERVAL so it's safe to call from every
    Janitor cycle without hammering Firebase or the disk.
    """
    now  = time.time()
    last = _RECONCILE_LAST_RUN.get(project, 0.0)
    if now - last < RECONCILE_INTERVAL:
        return
    _RECONCILE_LAST_RUN[project] = now

    log.info(f"[Reconcile] Running for project: {project}")

    remote_inv = _fb_get(inventory_path(project))
    if not remote_inv or not isinstance(remote_inv, dict):
        log.debug(f"[Reconcile] {project}: no remote inventory yet — nothing to compare.")
        return

    # FIX 17 (v8) — Issue 3 backstop: reconcile FOLDERS too, not just files.
    # Even with the atomic-locking fix in _get_or_create_folder_uuid, this
    # pass is cheap insurance: it walks Firebase's authoritative folder
    # inventory and (re)creates on disk + in local inventory anything this
    # device doesn't already have, keyed by folder_uuid so it can never
    # collide with a same-named folder elsewhere in the tree.
    remote_folders = remote_inv.get("folders", {})
    if isinstance(remote_folders, dict) and remote_folders:
        local_inv_for_folders = get_local_inventory(project)
        local_folders = local_inv_for_folders.get("folders", {})
        folders_checked   = 0
        folders_recovered = 0
        for folder_uuid, remote_folder_meta in list(remote_folders.items()):
            if not isinstance(remote_folder_meta, dict):
                continue
            folders_checked += 1
            already_local = local_folders.get(folder_uuid)
            local_path = uuid_to_local_path_from_meta(project, folder_uuid, remote_folder_meta)
            missing_on_disk = not (local_path and local_path.exists())
            if already_local is None or missing_on_disk:
                reason = 'no local record' if already_local is None else 'absent from disk'
                log.warning(
                    f"[Reconcile:Folders] '{remote_folder_meta.get('name', folder_uuid)}' "
                    f"uuid={folder_uuid} missing ({reason}) — recreating at "
                    f"{local_path}."
                )
                try:
                    _apply_create_folder(project, folder_uuid, remote_folder_meta)
                    folders_recovered += 1
                except Exception as e:
                    log.error(f"[Reconcile:Folders] Re-create failed for {folder_uuid}: {e}",
                              exc_info=True)
        if folders_recovered:
            log.info(f"[Reconcile:Folders] {project}: recreated {folders_recovered} "
                     f"folder(s) out of {folders_checked} checked.")
        else:
            log.debug(f"[Reconcile:Folders] {project}: {folders_checked} folder(s) "
                      f"checked, all present.")

    remote_files = remote_inv.get("files", {})
    if not isinstance(remote_files, dict) or not remote_files:
        log.debug(f"[Reconcile] {project}: no remote files to reconcile.")
        return

    local_inv   = get_local_inventory(project)
    local_files = local_inv.get("files", {})

    checked      = 0
    recovered    = 0
    skipped_hash = 0

    for file_uuid, remote_meta in list(remote_files.items()):
        if not isinstance(remote_meta, dict):
            continue
        if checked >= MAX_RECONCILE_PER_RUN:
            log.debug(f"[Reconcile] Capped at {MAX_RECONCILE_PER_RUN} entries this cycle "
                      f"for {project}; remainder will be checked next cycle.")
            break
        checked += 1

        # Skip anything already mid-apply (normal replay, a corruption retry,
        # or a previous reconciliation hit still running) — never overlap.
        if file_uuid in _APPLYING_UUIDS:
            continue

        local_meta = local_files.get(file_uuid)
        local_path = _uuid_to_local_path_from_inv(project, file_uuid, local_inv)

        needs_recovery = False
        reason = ""

        if local_meta is None:
            needs_recovery, reason = True, "no local inventory record"
        elif not local_path or not local_path.exists():
            needs_recovery, reason = True, "missing from disk"
            _reconcile_cache_clear(project, file_uuid)
        else:
            expected_hash = remote_meta.get("checksum", "")
            if expected_hash:
                # FIX 12b: skip the hash entirely if this file's mtime/size
                # haven't moved since the last time we confirmed its hash
                # matched Firebase — nothing changed, so re-hashing can only
                # reproduce the answer we already have.
                try:
                    st = local_path.stat()
                    current_stamp = (st.st_mtime, st.st_size)
                except Exception:
                    current_stamp = None

                cached_stamp = _reconcile_cache_get(project, file_uuid)

                if current_stamp is not None and cached_stamp == current_stamp:
                    skipped_hash += 1
                    actual_hash = expected_hash  # trust the cached verification
                else:
                    try:
                        actual_hash = _sha256(local_path)
                    except Exception:
                        actual_hash = None

                if actual_hash != expected_hash:
                    needs_recovery, reason = True, "on-disk hash mismatch"
                    _reconcile_cache_clear(project, file_uuid)
                elif current_stamp is not None:
                    # Hash confirmed (freshly or via cache) — remember this
                    # mtime/size so the next cycle can skip the hash too.
                    _reconcile_cache_set(project, file_uuid, *current_stamp)

        if needs_recovery:
            log.warning(f"[Reconcile] '{remote_meta.get('name', file_uuid)}' "
                        f"({reason}) — re-triggering apply.")
            try:
                # Fresh gsid guarantees it's newer than any existing checkpoint,
                # so _apply_create_file's own conflict check won't skip it.
                fresh_gsid = _next_gsid(project)
                _apply_create_file(project, file_uuid, remote_meta, fresh_gsid)
                recovered += 1
                # The file on disk is about to be rewritten by the re-apply;
                # its old mtime/size stamp (if any) is no longer meaningful.
                _reconcile_cache_clear(project, file_uuid)
            except Exception as e:
                log.error(f"[Reconcile] Re-apply failed for {file_uuid}: {e}")

    # Prune cache entries for uuids that no longer appear in Firebase's
    # inventory at all (deleted files) — keeps the cache bounded over a
    # long-running process instead of growing forever.
    proj_cache = _RECONCILE_VERIFIED.get(project)
    if proj_cache:
        for stale_uuid in list(proj_cache.keys()):
            if stale_uuid not in remote_files:
                proj_cache.pop(stale_uuid, None)

    if recovered:
        log.info(f"[Reconcile] {project}: re-triggered {recovered} file(s) "
                 f"out of {checked} checked this cycle "
                 f"({skipped_hash} skipped re-hash via mtime/size cache).")
    else:
        log.debug(f"[Reconcile] {project}: {checked} file(s) checked, all consistent "
                  f"({skipped_hash} skipped re-hash via mtime/size cache).")


def run_janitor(project: str):
    log.info(f"[Janitor] Running for project: {project}")

    # FIX 10: clear any stale in-flight upload marks before anything else,
    # so a crashed/interrupted upload can never permanently block future
    # syncs of that path. Cheap, in-memory, safe to run every cycle.
    try:
        _reap_stale_sender_marks()
    except Exception as e:
        log.warning(f"[Janitor] Stale-mark reap failed: {e}")

    # FIX 12: reconciliation pass. Deliberately runs BEFORE the transfer-index
    # early-return below — an empty transfer index means everything the
    # event pipeline knows about has already synced, which is exactly the
    # steady state where a file that silently never got a transfer entry at
    # all (the "truly missing" case) would otherwise never be caught.
    try:
        run_reconciliation(project)
    except Exception as e:
        log.warning(f"[Reconcile] Failed for {project}: {e}")

    try:
        transfer_data = _fb_get(transfer_path(project))
        if not transfer_data or not isinstance(transfer_data, dict):
            return

        service           = None
        MAX_ENTRIES_PER_RUN = 500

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

    except Exception as e:
        log.warning(f"[Janitor] Outer error: {e}")

    try:
        _prune_journal(project)
    except Exception as e:
        log.warning(f"[Janitor] Prune error: {e}")


def _janitor_process_entry(project: str, file_uuid: str, entry: dict, service):
    """
    FIX 8: started_at default changed from _now_ts() (always young) to 0
    (always old enough). A missing started_at means the entry was written by
    an older code version and should be cleaned up, not held forever.
    """
    status = entry.get("status", "")
    MIN_ENTRY_AGE_BEFORE_CLEANUP = 5 * 60  # 5 minutes

    # FIX 8: default 0 means age = current_time, so old entries are not frozen
    entry_age = _now_ts() - entry.get("started_at", 0)
    if entry_age < MIN_ENTRY_AGE_BEFORE_CLEANUP:
        log.debug(f"[Janitor] Entry {file_uuid} is {int(entry_age)}s old — "
                  f"skipping (min age {MIN_ENTRY_AGE_BEFORE_CLEANUP}s).")
        return

    if status == "IN_PROGRESS":
        started = entry.get("started_at", 0)
        if _now_ts() - started > TRANSFER_TIMEOUT:
            log.warning(f"[Janitor] Transfer {file_uuid} timed out – marking FAILED")
            _fb_set(f"{transfer_path(project)}/{file_uuid}/status", "FAILED")
        return

    if status not in ("UPLOAD_COMPLETE",):
        return

    registered_servers = list(LIVE_STATE.get("registered", []))
    sender_name        = entry.get("sender", "")
    target_receivers   = [srv for srv in registered_servers if srv != sender_name]

    if not target_receivers:
        log.debug(f"[Janitor] No receivers registered yet for {file_uuid}. Skipping cleanup.")
        return

    sync_progress = entry.get("sync_progress", {})
    all_done = all(sync_progress.get(srv) == "COMPLETED" for srv in target_receivers)

    if not all_done:
        pending = [s for s in target_receivers if sync_progress.get(s) != "COMPLETED"]
        log.debug(f"[Janitor] Consensus pending for {file_uuid}. Waiting for: {pending}")
        return

    my_name = get_device_name()

    if sender_name == my_name:
        log.info(f"[Janitor] ALL servers confirmed for {file_uuid} – As Sender, cleaning Cloud RAM")

        if service is None:
            service = get_drive_service()

        if service:
            chunks_raw = entry.get("chunks", {})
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

        try:
            _fb_delete(f"{transfer_path(project)}/{file_uuid}")
            log.info(f"[Janitor] Transfer index {file_uuid} pruned by Sender.")
        except Exception as e:
            log.error(f"[Janitor] Failed to delete Firebase node: {e}")

    else:
        log.debug(f"[Janitor] Consensus reached for {file_uuid}, "
                  f"leaving cleanup to Sender ({sender_name})")


def _prune_journal(project: str):
    all_servers = list(LIVE_STATE["registered"])
    if not all_servers:
        return

    min_checkpoint = None
    for srv in all_servers:
        chk_path = f"ProjectSync/{project}/checkpoints/{srv}"
        chk      = _fb_get(chk_path)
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


# ══════════════════════════════════════════════════════════════════════════════
# Async Event Queues
# ══════════════════════════════════════════════════════════════════════════════

import queue

_transfer_event_queue: queue.Queue = queue.Queue()

def _transfer_queue_worker():
    log.debug("[TransferQueue] Worker thread started.")
    while True:
        try:
            project, evt_path, data = _transfer_event_queue.get()
            _ensure_project_state(project)

            with PROJECT_SYNC_LOCK:
                if evt_path == "/":
                    incoming = (
                        {str(i): v for i, v in enumerate(data) if v is not None}
                        if isinstance(data, list) else (data or {})
                    )
                    current = PROJECT_SYNC_STATE[project]["transfer"]
                    for file_uuid, incoming_entry in incoming.items():
                        if not isinstance(incoming_entry, dict):
                            continue
                        existing = current.get(file_uuid)
                        if existing is None:
                            # brand new file we didn't know about -- always accept
                            current[file_uuid] = incoming_entry
                        else:
                            # only accept if the incoming copy is same-age or NEWER
                            if incoming_entry.get("_synced_at", 0) >= existing.get("_synced_at", 0):
                                current[file_uuid] = incoming_entry
                            # else: stale snapshot data for this key -- ignore it,
                            # keep the newer local state. THIS is the actual fix.
                    # NOTE: we deliberately never delete a key just because this
                    # snapshot doesn't mention it -- that was the original bug.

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
            log.error(f"[TransferQueue] Critical Mirror Update Failed: {e}")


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
        return

    if evt_path == "/":
        if isinstance(data, dict):
            for gsid, entry in sorted(data.items()):
                if isinstance(entry, dict):
                    _process_journal_logic(project, gsid, entry)
        return

    gsid = evt_path.lstrip("/").split("/")[0]
    if gsid and isinstance(data, dict):
        _process_journal_logic(project, gsid, data)


def _process_journal_logic(project: str, gsid: str, entry: dict):
    if entry.get("origin") == get_device_name() or gsid <= get_checkpoint(project):
        return
    try:
        _apply_journal_entry(project, gsid, entry)
        set_checkpoint(project, gsid)
        _fire_gui_update()
    except Exception as e:
        log.error(f"[Journal] Apply failed: {e}")


def _on_transfer_event(project: str, event):
    data     = event.data
    evt_path = getattr(event, "path", "/")
    _transfer_event_queue.put((project, evt_path, data))


# ══════════════════════════════════════════════════════════════════════════════
# Helpers
# ══════════════════════════════════════════════════════════════════════════════

def _now() -> str:
    return datetime.datetime.now().isoformat(timespec="seconds")

def _now_ts() -> int:
    return int(time.time())