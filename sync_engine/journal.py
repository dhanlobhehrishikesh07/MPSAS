"""
sync_engine.journal
──────────────────────
Layer L2 — Journal index (one of the "3-index" system).

An append-only, timestamped log of every action (CREATE, CREATE_FOLDER,
MOVE, COPY, DELETE) broadcast to Firebase so every other device can replay
what it missed, plus this device's own checkpoint (how far into the journal
it has replayed), which is RAM-first and flushed to disk on a counter/time
threshold rather than on every single update.
"""
import threading
import time
import uuid

import debug_logger as log
from .config import SERVER_DIR
from .utils import _now_ts
from .firebase_client import _fb_set, get_device_name

def journal_path(project: str) -> str:
    return f"ProjectSync/{project}/journal"

def checkpoint_path(project: str) -> str:
    return f"ProjectSync/{project}/checkpoints/{get_device_name()}"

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

