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


def _fb_transaction(path: str, update_fn):
    """Atomically applies update_fn(current_value) -> new_value at path.

    ISSUE 1 FIX — Surgery 2: used to stamp a monotonic `rev` on every
    Transfer-entry write. Firebase's transaction() mechanism re-invokes
    update_fn (possibly more than once) if it detects a conflicting
    concurrent write to the same path, so the increment is atomic at the
    source even if two chunk-writers race to bump the same file_uuid's rev
    — that race is exactly what plain read-then-write (_fb_get + _fb_set)
    would NOT protect against, which is why this exists as its own helper
    instead of being folded into _fb_set.

    Returns the new value on success, or None if unavailable/failed (the
    caller should treat that the same as "write didn't happen" — same
    fallback posture as every other _fb_* helper here).
    """
    log.debug(f"[Firebase] TRANSACTION {path} — requesting atomic update ...")
    ref = _fb_ref(path)
    if not ref:
        log.warning(f"[Firebase] TRANSACTION {path}: no reference available — update was NOT sent")
        return None
    t0 = time.monotonic()
    try:
        result = ref.transaction(update_fn)
        elapsed = time.monotonic() - t0
        log.debug(f"[Firebase] Firebase TRANSACTION: {path} OK ({elapsed*1000:.1f}ms) -> {result!r}")
        return result
    except Exception as e:
        elapsed = time.monotonic() - t0
        log.error(f"[Firebase] Firebase TRANSACTION failed ({path}) after {elapsed*1000:.1f}ms: {e}",
                  exc_info=True)
        return None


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
# MultiGate Section 3 — Fleet Coordination Layer support
# ══════════════════════════════════════════════════════════════════════════════
# Per Table 0 of MPSAS_Dynamic_MultiGate_Developer_Guide.docx, Section 3
# "extends _fb_transaction" — in practice this means adding the one new
# Firebase primitive the Fleet Coordination Layer needs that _fb_transaction
# alone doesn't give it: a server-authoritative "what time is it right now"
# reading. `_fb_transaction` already covers the atomic pool-decrement need
# (fleet_client.try_lease uses it directly, unmodified). This is the other
# half — guide 3.4's "server timestamps only for shared Firebase flags"
# caution needs a way to *read* server time, not just *write* one.
#
# JUDGMENT CALL: the guide never specifies how to obtain a server-authoritative
# "now" for comparison purposes (as opposed to writing a
# ServerValue.TIMESTAMP, which only ever resolves to "the moment this write
# lands" — useful for stamping an event, not for answering "has the future
# point I stamped earlier passed yet?"). The standard technique for Realtime
# Database is a round trip: write ServerValue.TIMESTAMP to a small scratch
# path, then read it straight back — both legs resolved server-side, so the
# result is immune to local clock skew (guide 3.4/4.7's exact caution).
# This is a network round trip (one SET + one GET), so it is NOT meant to be
# called on every monitor tick — fleet_client.py caches the resulting
# skew-vs-local-clock offset and refreshes it periodically instead of
# calling this every time it needs "now". See fleet_client.py's
# _refresh_clock_skew() for that caching pattern.
def _fb_server_now_ms(probe_path: str = "_meta/server_time_probe"):
    """Best-effort server-authoritative current time, in epoch milliseconds.

    Returns None if Firebase is unreachable/not initialised — callers must
    treat that the same as every other _fb_* helper's failure mode (fall
    back conservatively, do not assume a value).
    """
    try:
        import firebase_admin  # noqa: F401  (import-check only; see note below)
    except Exception as e:
        log.warning(f"[Firebase] _fb_server_now_ms: firebase_admin unavailable ({e})")
        return None

    # NOTE: firebase_admin's Python `db` module has never exposed a
    # `ServerValue` class (unlike the Node.js/Java Admin SDKs) — see
    # https://github.com/firebase/firebase-admin-python/issues/284.
    # The Realtime Database REST API (which this SDK wraps) still
    # recognises the raw `{".sv": "timestamp"}` sentinel dict as a
    # server-timestamp placeholder, so we write that literal instead of
    # a `rtdb.ServerValue.TIMESTAMP` attribute that doesn't exist.
    _fb_set(probe_path, {"ts": {".sv": "timestamp"}})
    result = _fb_get(probe_path)
    if not isinstance(result, dict) or "ts" not in result or not isinstance(result["ts"], (int, float)):
        log.warning(f"[Firebase] _fb_server_now_ms: probe at {probe_path} did not "
                    f"return a resolved server timestamp ({result!r}) — Firebase "
                    f"may be unreachable or the write didn't land yet")
        return None
    ts = int(result["ts"])
    log.debug(f"[Firebase] _fb_server_now_ms: resolved server time = {ts}ms (via {probe_path})")
    return ts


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
