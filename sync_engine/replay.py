"""
sync_engine.replay
─────────────────────
Layer L3 — Journal replay (bootstrap for a device coming back online).

On startup/reconnect, fetches the whole journal, filters to entries newer
than this device's saved checkpoint, and applies each one in order via the
apply_* handlers (skipping entries this device itself originated). Also
provides the dispatcher used by the live stream path (stream_bridge.py).

═══════════════════════════════════════════════════════════════════════════
ISSUE 2 FIX — Surgery 2: per-uuid gate on the bootstrap path too
═══════════════════════════════════════════════════════════════════════════
This module ran the identical flawed scalar-checkpoint comparison the live
stream path had — found by auditing the codebase for the same bug shape
after Surgery 1 fixed stream_bridge.py. A device that restarts loses the
in-memory per-uuid last-applied-gsid map entirely (not persisted, by
design — same pattern as Issue 1's _transfer_ready_events), so on
reconnect this function used to re-fetch the whole Journal and filter
using the same global scalar, permanently re-missing the same "late"
entries a second time, now across restarts too.

The scalar checkpoint is still read here as `checkpoint` — but ONLY to
trim which entries are worth re-fetching/re-considering at all, purely for
bootstrap efficiency. It must never again be the reason an individual
entry is skipped; that decision now belongs entirely to state.py's
per-uuid get_last_applied_gsid/set_last_applied_gsid, the same gate
stream_bridge.py uses on the live path.
"""
import debug_logger as log
from .firebase_client import _fb_get, get_device_name
from .journal import get_checkpoint, set_checkpoint, journal_path
from .state import get_last_applied_gsid, set_last_applied_gsid
from .apply_ops import (
    _apply_create_folder, _apply_create_file, _apply_move,
    _apply_copy, _apply_delete,
)

def replay_journal(project: str):
    # ISSUE 2 FIX — Surgery 2: coarse range trim only — efficiency, NOT a
    # gate. The per-uuid comparison below is what actually decides
    # skip-or-apply for each candidate entry.
    checkpoint   = get_checkpoint(project)
    log.info(f"[Replay] Project={project}  checkpoint={checkpoint or 'NONE'} "
             f"(resume bookmark — range-trim only, not a skip gate)")

    journal_data = _fb_get(journal_path(project))
    if not journal_data or not isinstance(journal_data, dict):
        log.info(f"[Replay] No journal entries for {project}")
        return

    entries    = sorted(journal_data.items(), key=lambda x: x[0])
    # Still trim the coarse fetch range for efficiency (no need to re-walk
    # the entire journal history every reconnect) — but this is NOT the
    # skip decision; see the per-uuid gate inside the loop below.
    candidates = [(gsid, e) for gsid, e in entries if gsid > checkpoint]

    if not candidates:
        log.info(f"[Replay] {project} is fully synced.")
        return

    log.info(f"[Replay] Considering {len(candidates)} candidate entries for {project}")

    applied = skipped = 0
    for gsid, entry in candidates:
        item_uuid = entry.get("uuid", "")
        action    = entry.get("action", "")
        gate_key  = f"CREATE_FOLDER:{item_uuid}" if action == "CREATE_FOLDER" else item_uuid

        if entry.get("origin") == get_device_name():
            set_checkpoint(project, gsid)
            if gate_key:
                set_last_applied_gsid(gate_key, gsid)  # keep the per-uuid map warm too
            continue

        if gate_key and gsid <= get_last_applied_gsid(gate_key):
            log.debug(f"[Journal:Duplicate] Replay skip gsid={gsid} uuid={item_uuid} "
                      f"(already applied a same-or-newer gsid for THIS file)")
            skipped += 1
            continue

        try:
            _apply_journal_entry(project, gsid, entry)
            if gate_key:
                set_last_applied_gsid(gate_key, gsid)
            set_checkpoint(project, gsid)
            applied += 1
            log.debug(f"[Journal:ReorderRecovered] Replay applied gsid={gsid} uuid={item_uuid} "
                      f"(would have been wrongly skipped by the old global-scalar gate)")
        except Exception as e:
            log.error(f"[Replay] Failed to apply gsid={gsid}: {e}", exc_info=True)

    log.info(f"[Replay] {project}: {applied} applied, {skipped} duplicate-skipped "
             f"out of {len(candidates)} candidates")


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

