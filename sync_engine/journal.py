"""
sync_engine.journal
──────────────────────
Layer L2 — Journal index (one of the "3-index" system).

An append-only, timestamped log of every action (CREATE, CREATE_FOLDER,
MOVE, COPY, DELETE) broadcast to Firebase so every other device can replay
what it missed, plus this device's own checkpoint (how far into the journal
it has replayed), which is RAM-first and flushed to disk on a counter/time
threshold rather than on every single update.

LOGGING NOTE: every journal entry write logs its generated gsid (global
sequence id) so it can be cross-referenced against the corresponding
Firebase SET line in firebase_client.py and, later, against replay.py
picking it back up on another device. Checkpoint flushes log the
counter/time trigger that caused them, since "why did it flush now" is a
common debugging question.

═══════════════════════════════════════════════════════════════════════════
ISSUE 2 FIX — scalar checkpoint re-scoped to "resume bookmark" only
═══════════════════════════════════════════════════════════════════════════
get_checkpoint()/set_checkpoint() are kept exactly as they were — the
scalar is NOT being removed, still gets flushed to disk, and is still
useful. Its job just changes: it is no longer read anywhere as the thing
that decides skip-or-apply for a Journal entry (see state.py's per-uuid
_journal_last_applied and stream_bridge.py/replay.py/apply_ops.py for the
per-uuid gate that replaces it for that purpose). It remains a "how far
have I gotten, roughly" bookmark, useful for trimming a bootstrap replay's
fetch range for efficiency.

publish_safe_checkpoint() below is new: it writes a SECOND, separate
Firebase node (checkpoints_safe/{device}) holding the provably-safe prune
floor from state.get_safe_prune_floor(). janitor.py reads THAT node, never
the live checkpoints/{device} scalar this module's set_checkpoint() writes
— so a prune decision never has to trust a value that can legitimately
race ahead of what's actually been applied.
"""
import threading
import time
import uuid

import debug_logger as log
from .config import SERVER_DIR
from .utils import _now_ts
from .firebase_client import _fb_set, get_device_name
from .state import get_safe_prune_floor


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
    gsid = f"{ts:016d}_{uuid.uuid4().hex[:8]}"
    log.debug(f"[Journal] _next_gsid({project}) -> {gsid}")
    return gsid


def write_journal_entry(project: str, action: str, item_uuid: str, meta: dict) -> str:
    log.debug(f"[Journal] write_journal_entry: START project='{project}' action={action} "
              f"uuid={item_uuid} meta_keys={list(meta.keys())}")
    gsid  = _next_gsid(project)
    entry = {
        "action":    action,
        "uuid":      item_uuid,
        "meta":      meta,
        "origin":    get_device_name(),
        "timestamp": _now_ts(),
        "gsid":      gsid,
    }
    t0 = time.monotonic()
    _fb_set(f"{journal_path(project)}/{gsid}", entry)
    log.info(f"[Journal] {action} uuid={item_uuid} gsid={gsid} in {project} "
             f"(broadcast to Firebase in {(time.monotonic()-t0)*1000:.1f}ms, origin={entry['origin']})")
    return gsid


def get_checkpoint(project: str) -> str:
    if project not in _checkpoint_ram:
        log.debug(f"[Journal] get_checkpoint: RAM MISS for '{project}' — reading .checkpoint file from disk")
        try:
            p = SERVER_DIR / project / ".checkpoint"
            if p.exists():
                _checkpoint_ram[project] = p.read_text().strip()
                log.debug(f"[Journal] get_checkpoint: loaded checkpoint gsid={_checkpoint_ram[project]!r} "
                          f"from {p}")
            else:
                _checkpoint_ram[project] = ""
                log.debug(f"[Journal] get_checkpoint: no checkpoint file at {p} — starting from empty (replay everything)")
        except Exception as e:
            _checkpoint_ram[project] = ""
            log.warning(f"[Journal] get_checkpoint: failed to read checkpoint for '{project}': {e} — "
                        f"defaulting to empty")
    else:
        log.debug(f"[Journal] get_checkpoint: RAM HIT for '{project}' -> {_checkpoint_ram[project]!r}")
    return _checkpoint_ram[project]


def set_checkpoint(project: str, gsid: str):
    previous = _checkpoint_ram.get(project, "")
    _checkpoint_ram[project] = gsid
    _checkpoint_counter[project] = _checkpoint_counter.get(project, 0) + 1
    _checkpoint_dirty[project]   = True

    now        = time.monotonic()
    count      = _checkpoint_counter[project]
    last_flush = _checkpoint_last_flush.get(project, 0.0)
    time_since_flush = now - last_flush

    log.debug(f"[Journal] set_checkpoint({project}): {previous!r} -> {gsid!r} "
              f"(pending_writes={count}, {time_since_flush:.2f}s since last flush)")

    if count >= 50 or time_since_flush >= 2.0:
        reason = "counter>=50" if count >= 50 else "time>=2.0s"
        log.debug(f"[Journal] set_checkpoint({project}): flush trigger met ({reason}) — flushing to disk")
        _flush_checkpoint(project)


def _flush_checkpoint(project: str):
    gsid = _checkpoint_ram.get(project, "")
    try:
        p = SERVER_DIR / project / ".checkpoint"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(gsid)
        pending = _checkpoint_counter.get(project, 0)
        _checkpoint_counter[project]    = 0
        _checkpoint_last_flush[project] = time.monotonic()
        _checkpoint_dirty[project]      = False
        log.debug(f"[Journal] _flush_checkpoint({project}): wrote gsid={gsid!r} to {p} "
                  f"({pending} write(s) coalesced into this flush)")
    except Exception as e:
        log.error(f"[Journal] Checkpoint flush failed for {project}: {e}", exc_info=True)


# ═══════════════════════════════════════════════════════════════════════════
# ISSUE 2 FIX — Surgery 3: provably-safe prune floor, published separately
# ═══════════════════════════════════════════════════════════════════════════
def safe_checkpoint_path(project: str) -> str:
    return f"ProjectSync/{project}/checkpoints_safe/{get_device_name()}"


def publish_safe_checkpoint(project: str):
    """Writes this device's provably-safe Journal prune floor to a SECOND
    Firebase node, separate from checkpoint_path()'s live resume-bookmark.
    Cheap, periodic, out-of-band — never on the live-apply hot path — so
    janitor.py can read every device's floor without ever touching (or
    trusting) the scalar stream_bridge.py uses to decide skip-or-apply."""
    floor = get_safe_prune_floor(project, fallback=get_checkpoint(project))
    try:
        _fb_set(safe_checkpoint_path(project), floor)
        log.debug(f"[Journal] publish_safe_checkpoint({project}): published floor={floor!r} "
                  f"to {safe_checkpoint_path(project)}")
    except Exception as e:
        log.error(f"[Journal] publish_safe_checkpoint({project}) failed: {e}", exc_info=True)
