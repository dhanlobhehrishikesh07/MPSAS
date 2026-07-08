"""
sync_engine.firebase_client
─────────────────────────────
Layer L1 — Shared external client: Firebase Realtime Database.

Thin wrapper around firebase-admin (imported lazily, inside functions, to
match the original code exactly) plus device-identity resolution. Every
other module reads/writes Firebase exclusively through the _fb_* helpers
here rather than touching firebase_admin directly.

LOGGING NOTE: every _fb_* call logs the exact database path it targets and
how long the round-trip took. Payload bodies are summarized (type + size /
key count) rather than dumped in full at INFO level to keep the log
readable; the full payload is emitted at DEBUG so it's still there when you
need to see exactly what was sent.
"""
import socket
import time
from pathlib import Path

import debug_logger as log
from .config import APP_DIR, FIREBASE_KEY, FIREBASE_URL

_firebase_ready   = False
_firebase_error   = ""

_FIREBASE_META_KEYS = frozenset({
    "hostname", "registered", "registered_at", "status", "last_seen"
})


def _summarize_payload(data) -> str:
    """Small helper used only for log messages — describes a payload's
    shape without necessarily dumping potentially-large content at INFO
    level."""
    try:
        if isinstance(data, dict):
            return f"dict with {len(data)} key(s): {list(data.keys())[:10]}"
        if isinstance(data, (list, tuple)):
            return f"{type(data).__name__} with {len(data)} item(s)"
        if isinstance(data, str):
            return f"str, {len(data)} chars"
        return f"{type(data).__name__}: {data!r}"
    except Exception:
        return f"<unsummarizable {type(data).__name__}>"


def init_firebase(key_path: str = None) -> bool:
    global _firebase_ready, _firebase_error
    _firebase_error = ""
    key = Path(key_path) if key_path else FIREBASE_KEY
    log.section("Firebase initialization")
    log.debug(f"[Firebase] init_firebase: requested key_path={key_path!r}, resolved key={key}")

    if not key.exists():
        _firebase_error = f"Key file not found: {key}"
        log.warning(f"[Firebase] init_firebase: {_firebase_error}")
        return False
    log.debug(f"[Firebase] init_firebase: key file found ({key.stat().st_size} bytes) — importing firebase_admin")

    t0 = time.monotonic()
    try:
        import firebase_admin
        from firebase_admin import credentials, db as rtdb
        if firebase_admin._apps:
            log.info("[Firebase] init_firebase: app already initialised – reusing existing app "
                     f"({len(firebase_admin._apps)} app(s) registered)")
            _firebase_ready = True
            return True

        log.debug(f"[Firebase] init_firebase: loading service-account certificate from {key}")
        cred = credentials.Certificate(str(key))
        log.debug(f"[Firebase] init_firebase: certificate loaded for project_id={cred.project_id!r}. "
                  f"Calling initialize_app(databaseURL={FIREBASE_URL!r}) ...")
        firebase_admin.initialize_app(cred, {"databaseURL": FIREBASE_URL})
        _firebase_ready = True
        elapsed = time.monotonic() - t0
        log.info(f"[Firebase] Firebase connected. Project: {cred.project_id}  URL: {FIREBASE_URL}  "
                 f"(init took {elapsed:.3f}s)")
        return True
    except ImportError as e:
        _firebase_error = "firebase-admin not installed."
        log.error(f"[Firebase] init_firebase: {_firebase_error} ({e})")
    except Exception as e:
        _firebase_error = str(e)
        log.error(f"[Firebase] init_firebase failed after {time.monotonic()-t0:.3f}s: {e}", exc_info=True)
    _firebase_ready = False
    return False


def firebase_status() -> str:
    if _firebase_ready:
        status = "CONNECTED ✓"
    elif _firebase_error:
        status = f"OFFLINE – {_firebase_error[:60]}"
    else:
        status = "OFFLINE (key not loaded)"
    log.debug(f"[Firebase] firebase_status() -> {status!r}")
    return status


def _fb_ref(path: str):
    if not _firebase_ready:
        log.debug(f"[Firebase] _fb_ref({path}): SKIPPED — Firebase not ready (not initialised or init failed)")
        return None
    try:
        from firebase_admin import db as rtdb
        ref = rtdb.reference(path)
        log.debug(f"[Firebase] _fb_ref({path}): reference object obtained OK")
        return ref
    except Exception as e:
        log.error(f"[Firebase] _fb_ref({path}) failed: {e}", exc_info=True)


def _fb_set(path: str, data):
    log.debug(f"[Firebase] SET {path} <- {_summarize_payload(data)}")
    ref = _fb_ref(path)
    if ref:
        t0 = time.monotonic()
        try:
            ref.set(data)
            elapsed = time.monotonic() - t0
            log.debug(f"[Firebase] Firebase SET: {path} OK ({elapsed*1000:.1f}ms) — payload: {_summarize_payload(data)}")
        except Exception as e:
            elapsed = time.monotonic() - t0
            log.error(f"[Firebase] Firebase SET failed ({path}) after {elapsed*1000:.1f}ms: {e}", exc_info=True)
    else:
        log.warning(f"[Firebase] SET {path}: no reference available — write was NOT sent to Firebase")


def _fb_update(path: str, data: dict):
    log.debug(f"[Firebase] UPDATE {path} <- {_summarize_payload(data)}")
    ref = _fb_ref(path)
    if ref:
        t0 = time.monotonic()
        try:
            ref.update(data)
            elapsed = time.monotonic() - t0
            log.debug(f"[Firebase] Firebase UPDATE: {path} OK ({elapsed*1000:.1f}ms) — payload: {_summarize_payload(data)}")
        except Exception as e:
            elapsed = time.monotonic() - t0
            log.error(f"[Firebase] Firebase UPDATE failed ({path}) after {elapsed*1000:.1f}ms: {e}", exc_info=True)
    else:
        log.warning(f"[Firebase] UPDATE {path}: no reference available — write was NOT sent to Firebase")


def _fb_push(path: str, data: dict):
    log.debug(f"[Firebase] PUSH {path} <- {_summarize_payload(data)}")
    ref = _fb_ref(path)
    if ref:
        t0 = time.monotonic()
        try:
            result = ref.push(data)
            elapsed = time.monotonic() - t0
            new_key = getattr(result, "key", None)
            log.debug(f"[Firebase] Firebase PUSH: {path} OK ({elapsed*1000:.1f}ms) -> new key={new_key!r} — "
                      f"payload: {_summarize_payload(data)}")
        except Exception as e:
            elapsed = time.monotonic() - t0
            log.error(f"[Firebase] Firebase PUSH failed ({path}) after {elapsed*1000:.1f}ms: {e}", exc_info=True)
    else:
        log.warning(f"[Firebase] PUSH {path}: no reference available — write was NOT sent to Firebase")


def _fb_delete(path: str):
    log.debug(f"[Firebase] DELETE {path}")
    ref = _fb_ref(path)
    if ref:
        t0 = time.monotonic()
        try:
            ref.delete()
            elapsed = time.monotonic() - t0
            log.debug(f"[Firebase] Firebase DELETE: {path} OK ({elapsed*1000:.1f}ms)")
        except Exception as e:
            elapsed = time.monotonic() - t0
            log.error(f"[Firebase] Firebase DELETE failed ({path}) after {elapsed*1000:.1f}ms: {e}", exc_info=True)
    else:
        log.warning(f"[Firebase] DELETE {path}: no reference available — nothing was deleted")


def _fb_get(path: str):
    log.debug(f"[Firebase] GET {path} — requesting ...")
    ref = _fb_ref(path)
    if ref:
        t0 = time.monotonic()
        try:
            result = ref.get()
            elapsed = time.monotonic() - t0
            log.debug(f"[Firebase] Firebase GET: {path} OK ({elapsed*1000:.1f}ms) -> {_summarize_payload(result)}")
            return result
        except Exception as e:
            elapsed = time.monotonic() - t0
            log.error(f"[Firebase] Firebase GET failed ({path}) after {elapsed*1000:.1f}ms: {e}", exc_info=True)
    else:
        log.warning(f"[Firebase] GET {path}: no reference available — returning None")
    return None


# ══════════════════════════════════════════════════════════════════════════════
# Device identity
# ══════════════════════════════════════════════════════════════════════════════

_DEVICE_NAME: str = ""


def get_device_name() -> str:
    global _DEVICE_NAME
    if _DEVICE_NAME:
        log.debug(f"[Firebase] get_device_name: cached -> {_DEVICE_NAME}")
        return _DEVICE_NAME
    try:
        hostname = socket.gethostname()
        _DEVICE_NAME = f"{hostname}_{APP_DIR.name}"
        log.debug(f"[Firebase] get_device_name: resolved hostname={hostname!r}, "
                  f"folder={APP_DIR.name!r} -> {_DEVICE_NAME}")
    except Exception as e:
        _DEVICE_NAME = "UnknownDevice"
        log.warning(f"[Firebase] get_device_name: socket.gethostname() failed ({e}) — "
                    f"falling back to {_DEVICE_NAME!r}")
    log.info(f"[Firebase] Device identity resolved: {_DEVICE_NAME}")
    return _DEVICE_NAME


def _is_valid_server_name(name: str) -> bool:
    s = name.strip() if name else ""
    valid = bool(s) and s not in _FIREBASE_META_KEYS
    log.debug(f"[Firebase] _is_valid_server_name({name!r}) -> {valid}")
    return valid
