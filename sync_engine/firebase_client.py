"""
sync_engine.firebase_client
─────────────────────────────
Layer L1 — Shared external client: Firebase Realtime Database.

Thin wrapper around firebase-admin (imported lazily, inside functions, to
match the original code exactly) plus device-identity resolution. Every
other module reads/writes Firebase exclusively through the _fb_* helpers
here rather than touching firebase_admin directly.
"""
import socket
from pathlib import Path

import debug_logger as log
from .config import APP_DIR, FIREBASE_KEY, FIREBASE_URL

_firebase_ready   = False
_firebase_error   = ""

_FIREBASE_META_KEYS = frozenset({
    "hostname", "registered", "registered_at", "status", "last_seen"
})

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

def _is_valid_server_name(name: str) -> bool:
    s = name.strip() if name else ""
    return bool(s) and s not in _FIREBASE_META_KEYS

