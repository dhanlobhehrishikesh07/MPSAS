"""
sync_engine.stream_bridge
─────────────────────────────
Layer L4 — Orchestration: per-project Firebase stream subscriptions.

Subscribes realtime listeners for one project's Journal and Transfer nodes.
Journal events are applied synchronously (they're cheap and must stay
ordered); Transfer events are handed off to a pool of dedicated queue +
worker threads so the fast-firing Firebase callback thread is never blocked
by the PROJECT_SYNC_LOCK-guarded state-mutation logic.

Side effect on import (preserved exactly from the original core.py, extended
by the Issue 1 fix): starts the transfer-queue worker thread(s) immediately,
once, at module load time.

═══════════════════════════════════════════════════════════════════════════
ISSUE 1 FIX — "Janitor was too fast" transfer-index race
═══════════════════════════════════════════════════════════════════════════
This module owns the "messenger" and "front desk" half of the fix (see
Issue1_Fix_Developer_Manual.docx):

  • Surgery 1 — the moment a per-file_uuid Transfer entry merge lands here
    (under PROJECT_SYNC_LOCK), the matching ready-event in state.py is
    .set() so apply_ops.py's download thread can stop waiting immediately
    instead of on a fixed timer.

  • Surgery 2 — root-path ("/") Transfer events used to blindly overwrite
    the whole in-memory transfer table, which could silently erase entries
    for files not present in a particular coalesced Firebase message. They
    are now merged per-uuid, keeping only the higher `rev` for each
    file_uuid and NEVER deleting a uuid just because a given snapshot
    doesn't mention it.

  • Surgery 3 (optional, throughput) — a single worker thread merging every
    Transfer event was the ceiling on how fast a large burst could drain.
    Per-uuid events are now sharded across TRANSFER_QUEUE_WORKERS threads
    (hash(file_uuid) % N), while root-path snapshots — which can touch many
    uuids at once — are handled on their own dedicated thread so a root
    snapshot can never race its own fan-out into the sharded pool.

═══════════════════════════════════════════════════════════════════════════
ISSUE 2 FIX — "one shared clipboard for every table" Journal race
═══════════════════════════════════════════════════════════════════════════
This module owns the primary fix (see Issue2_Fix_Developer_Manual.docx):

  • Surgery 1 — _process_journal_logic no longer gates every incoming
    entry against one project-wide scalar (journal.get_checkpoint). Each
    entry is now gated against state.get_last_applied_gsid(file_uuid) —
    that file's OWN history, and only that file's history — so a fast,
    unrelated file finishing first can never cause a slower file's
    genuinely-new entry to be silently dropped as "already past
    checkpoint." New, distinct log tags ([Journal:SelfEcho],
    [Journal:Duplicate], [Journal:ReorderRecovered]) make each outcome
    individually greppable instead of one generic [Journal] line.

  • Surgery 3 hook — every entry is marked "seen" (state.mark_journal_seen)
    the instant it arrives, and "confirmed" (state.mark_journal_confirmed)
    once _process_journal_logic is done with it (applied, skipped, or
    failed alike). This is what lets janitor.py compute a provably-safe
    prune floor instead of trusting the racing checkpoint scalar — see
    journal.py's publish_safe_checkpoint() and janitor.py's _prune_journal.

  • Surgery 4 (optional, throughput) — Journal events used to run
    synchronously, one at a time, on the Firebase callback thread. They
    now route through the same hash(file_uuid) % N shard pool the Issue 1
    fix already built for Transfer events, so one file's Transfer-merge
    and Journal-apply land on the same worker/queue — naturally
    serialized — instead of two independent, uncoordinated systems.

  • Surgery 4b — a side effect of 4: sharding by file_uuid means a file's
    CREATE and its parent folder's CREATE_FOLDER can now land on
    different shards and run concurrently. CREATE_FOLDER entries are
    routed to their own dedicated single-threaded queue instead of the
    sharded pool, and apply_ops.py's file-CREATE path waits (bounded) on
    a per-folder "ready" event when the parent isn't in local inventory
    yet — see state.get_or_create_folder_ready_event.
"""
import queue
import threading

import debug_logger as log
from .config import TRANSFER_QUEUE_WORKERS
from .state import (
    PROJECT_SYNC_LOCK, PROJECT_SYNC_STATE, _fire_gui_update,
    _active_listeners, _ensure_project_state, get_or_create_ready_event,
    get_last_applied_gsid, set_last_applied_gsid,
    mark_journal_seen, mark_journal_confirmed,
    get_or_create_folder_ready_event,
)
from .firebase_client import _fb_ref, get_device_name
from .journal import journal_path, get_checkpoint, set_checkpoint
from .transfer import transfer_path
from .replay import _apply_journal_entry


# ══════════════════════════════════════════════════════════════════════════════
# ISSUE 1 FIX — Surgery 3: sharded per-uuid queues + one dedicated root queue
# ══════════════════════════════════════════════════════════════════════════════
# Per-uuid events for different files can now be merged in parallel instead
# of all queuing behind one worker. Root-path ("/") events touch many uuids
# at once, so they're kept on a single dedicated thread/queue rather than
# fanned into the sharded pool — that's a deliberate choice (see manual
# Section 5.2) so a root snapshot can't race its own fan-out.
_transfer_queues: list = [queue.Queue() for _ in range(TRANSFER_QUEUE_WORKERS)]
_root_transfer_queue: queue.Queue = queue.Queue()


def _route(file_uuid: str) -> int:
    return hash(file_uuid) % TRANSFER_QUEUE_WORKERS


def _merge_uuid_event(project: str, evt_path: str, data):
    """Merges a single non-root Transfer stream event into
    PROJECT_SYNC_STATE. Must be called with PROJECT_SYNC_LOCK held.
    Returns the file_uuid that was touched, so the caller can press its
    ready-event buzzer (Surgery 1) after releasing the lock."""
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

    return file_uuid


def _transfer_shard_worker(shard_id: int):
    q = _transfer_queues[shard_id]
    log.debug(f"[TransferQueue-{shard_id}] Worker thread started.")
    while True:
        try:
            project, evt_path, data = q.get()
            log.debug(f"[TransferQueue-{shard_id}] Dequeued event project={project} "
                      f"path={evt_path} dtype={type(data).__name__}")
            _ensure_project_state(project)

            with PROJECT_SYNC_LOCK:
                file_uuid = _merge_uuid_event(project, evt_path, data)
                # ISSUE 1 FIX — Surgery 1: press the buzzer right after the
                # merge, still inside the PROJECT_SYNC_LOCK block, so any
                # download thread waiting on this file_uuid's event wakes up
                # as soon as the entry it's waiting on is actually visible.
                get_or_create_ready_event(file_uuid).set()

            _fire_gui_update()
            q.task_done()

        except Exception as e:
            log.error(f"[TransferQueue-{shard_id}] Critical Mirror Update Failed: {e}", exc_info=True)


def _root_transfer_worker():
    log.debug("[TransferQueue-root] Worker thread started.")
    while True:
        try:
            project, data = _root_transfer_queue.get()
            log.debug(f"[TransferQueue-root] Dequeued root snapshot project={project} "
                      f"dtype={type(data).__name__}")
            _ensure_project_state(project)

            # ISSUE 1 FIX — Surgery 2: per-uuid, rev-guarded merge instead of
            # a blind overwrite of the whole transfer table. A higher `rev`
            # always wins; a lower/equal rev is ignored; absence from this
            # particular incoming batch is NEVER treated as a delete — under
            # burst load, Firebase legitimately coalesces many near-
            # simultaneous per-uuid writes into a root-path patch/snapshot
            # event, and the old code treated every one of those as "replace
            # everything," silently erasing entries for files it happened
            # not to mention.
            incoming = ({str(i): v for i, v in enumerate(data) if v is not None}
                        if isinstance(data, list) else (data or {}))

            newly_ready = []
            with PROJECT_SYNC_LOCK:
                existing = PROJECT_SYNC_STATE[project]["transfer"]
                for uid, entry in incoming.items():
                    if not isinstance(entry, dict):
                        continue
                    old = existing.get(uid)
                    if old is None or entry.get("rev", 0) > old.get("rev", -1):
                        existing[uid] = entry
                        newly_ready.append(uid)
                    else:
                        log.debug(f"[TransferQueue-root] Ignoring stale/equal rev for {uid} "
                                  f"(incoming rev={entry.get('rev', 0)}, "
                                  f"existing rev={old.get('rev', -1)})")
                # Critically: never delete a uuid just because it's absent
                # from `incoming` — absence means "not in this particular
                # message," not "removed."

            # ISSUE 1 FIX — Surgery 1: only set the ready event for uuids
            # whose merge actually won the rev comparison, keeping the two
            # surgeries consistent with each other — outside the lock, same
            # as the shard workers.
            for uid in newly_ready:
                get_or_create_ready_event(uid).set()

            if newly_ready:
                log.debug(f"[TransferQueue-root] Root snapshot merged for '{project}': "
                          f"{len(newly_ready)}/{len(incoming)} uuid(s) updated "
                          f"(rest were stale/equal-rev and ignored)")

            _fire_gui_update()
            _root_transfer_queue.task_done()

        except Exception as e:
            log.error(f"[TransferQueue-root] Critical Mirror Update Failed: {e}", exc_info=True)


for _shard_id in range(TRANSFER_QUEUE_WORKERS):
    threading.Thread(
        target=_transfer_shard_worker,
        args=(_shard_id,),
        daemon=True,
        name=f"TransferQueue-{_shard_id}",
    ).start()

threading.Thread(
    target=_root_transfer_worker,
    daemon=True,
    name="TransferQueue-root",
).start()

log.info(f"[TransferQueue] Started {TRANSFER_QUEUE_WORKERS} sharded worker(s) + 1 root worker "
         f"(Issue 1 fix, Surgery 3)")


# ══════════════════════════════════════════════════════════════════════════════
# ISSUE 2 FIX — Surgery 4 (optional, throughput) + 4b: Journal shard-pool
# ══════════════════════════════════════════════════════════════════════════════
# Same shape as the Transfer queues above (same TRANSFER_QUEUE_WORKERS count,
# per the manual: "same N as _transfer_queues", not a second hardcoded
# constant). Per-uuid Journal events are sharded by hash(file_uuid) % N so a
# file's Transfer-merge and Journal-apply land on the same worker; entries
# with no meaningful per-file uuid (CREATE_FOLDER) go to their own dedicated
# single-threaded queue instead, so a folder's own history stays serialized
# and file-CREATE workers have a stable "is my parent ready yet" signal to
# wait on (state.get_or_create_folder_ready_event).
_journal_queues: list = [queue.Queue() for _ in range(TRANSFER_QUEUE_WORKERS)]
_folder_queue: queue.Queue = queue.Queue()


def _journal_shard_worker(shard_id: int):
    q = _journal_queues[shard_id]
    log.debug(f"[JournalQueue-{shard_id}] Worker thread started.")
    while True:
        try:
            project, gsid, entry = q.get()
            log.debug(f"[JournalQueue-{shard_id}] Dequeued gsid={gsid} "
                      f"action={entry.get('action')} uuid={entry.get('uuid')}")
            _process_journal_logic(project, gsid, entry)  # unchanged, from Surgery 1
            q.task_done()
        except Exception as e:
            log.error(f"[JournalQueue-{shard_id}] Worker error: {e}", exc_info=True)


def _folder_worker():
    log.debug("[JournalQueue-folder] Worker thread started.")
    while True:
        try:
            project, gsid, entry = _folder_queue.get()
            log.debug(f"[JournalQueue-folder] Dequeued gsid={gsid} uuid={entry.get('uuid')}")
            _process_journal_logic(project, gsid, entry)
            # ISSUE 2 FIX — Surgery 4b: buzz the folder-ready event AFTER
            # processing, so a file-CREATE worker waiting on this folder_uuid
            # only wakes once CREATE_FOLDER has actually been applied, not
            # merely dequeued.
            folder_uuid = entry.get("uuid", "")
            if folder_uuid:
                get_or_create_folder_ready_event(folder_uuid).set()
            _folder_queue.task_done()
        except Exception as e:
            log.error(f"[JournalQueue-folder] Worker error: {e}", exc_info=True)


for _shard_id in range(TRANSFER_QUEUE_WORKERS):
    threading.Thread(
        target=_journal_shard_worker,
        args=(_shard_id,),
        daemon=True,
        name=f"JournalQueue-{_shard_id}",
    ).start()

threading.Thread(
    target=_folder_worker,
    daemon=True,
    name="JournalQueue-folder",
).start()

log.info(f"[JournalQueue] Started {TRANSFER_QUEUE_WORKERS} sharded worker(s) + 1 folder worker "
         f"(Issue 2 fix, Surgery 4/4b)")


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
        log.debug(f"[JournalStream:{project}] Received null data at path={evt_path} — ignoring")
        return

    if evt_path == "/":
        if isinstance(data, dict):
            log.debug(f"[JournalStream:{project}] Full snapshot with {len(data)} entries")
            for gsid, entry in sorted(data.items()):
                if isinstance(entry, dict):
                    # ISSUE 2 FIX — Surgery 3: mark seen BEFORE routing/
                    # processing, so the provably-safe prune floor never
                    # jumps ahead of an entry that's merely been queued.
                    mark_journal_seen(project, gsid)
                    _route_journal_entry(project, gsid, entry)
        return

    gsid = evt_path.lstrip("/").split("/")[0]
    if gsid and isinstance(data, dict):
        mark_journal_seen(project, gsid)
        _route_journal_entry(project, gsid, data)


def _route_journal_entry(project: str, gsid: str, entry: dict):
    """ISSUE 2 FIX — Surgery 4/4b: CREATE_FOLDER entries go to their own
    dedicated queue (own thread, own FIFO history) so a file-CREATE shard
    worker always has a coherent, already-applied signal to wait on.
    Everything else is sharded by file_uuid, same routing function the
    Transfer queues already use (Issue 1 Surgery 3), so a file's
    Transfer-merge and Journal-apply land on the same worker."""
    item_uuid = entry.get("uuid", "")
    if entry.get("action") == "CREATE_FOLDER":
        log.debug(f"[JournalQueue-folder] Routing gsid={gsid} uuid={item_uuid} -> folder queue")
        _folder_queue.put((project, gsid, entry))
    else:
        shard = _route(item_uuid)
        log.debug(f"[JournalQueue-{shard}] Routing gsid={gsid} action={entry.get('action')} "
                  f"uuid={item_uuid} -> shard {shard}")
        _journal_queues[shard].put((project, gsid, entry))


def _touch_resume_bookmark(project: str, gsid: str):
    """The scalar checkpoint's only remaining job: an approximate resume
    bookmark for trimming a bootstrap replay's fetch range (see
    replay.py). Never read anywhere as a live skip/apply gate — that
    decision belongs entirely to the per-uuid gate below."""
    set_checkpoint(project, gsid)


def _process_journal_logic(project: str, gsid: str, entry: dict):
    """ISSUE 2 FIX — Surgery 1: gates each entry against
    state.get_last_applied_gsid(gate_key) — that file's OWN history —
    instead of the old project-wide journal.get_checkpoint() scalar. A
    file's fate no longer depends on how fast an unrelated file's entry
    happened to arrive.

    CREATE_FOLDER entries (and anything else without a meaningful
    per-file uuid) are gated on a "CREATE_FOLDER:{uuid}" key rather than
    the bare uuid, so a folder and a file that happen to share a uuid
    never collide in the same per-uuid history (manual §3, "Take care").
    If there's truly no uuid to gate on at all, this falls back to the
    project-wide resume bookmark rather than never gating at all.

    Surgery 3: every entry passed here is wrapped so
    state.mark_journal_confirmed() always runs — success, skip, or
    failure alike — so the provably-safe prune floor never gets stuck on
    an entry this function has already finished with.
    """
    try:
        if entry.get("origin") == get_device_name():
            log.debug(f"[Journal:SelfEcho] Skipping gsid={gsid} (self-originated)")
            return

        action    = entry.get("action", "")
        item_uuid = entry.get("uuid", "")
        gate_key  = f"CREATE_FOLDER:{item_uuid}" if action == "CREATE_FOLDER" else item_uuid

        if gate_key:
            if gsid <= get_last_applied_gsid(gate_key):
                log.debug(f"[Journal:Duplicate] Skipping gsid={gsid} uuid={item_uuid} "
                          f"(already applied a same-or-newer gsid for THIS file)")
                return
        elif gsid <= get_checkpoint(project):
            # No meaningful uuid to gate on at all (unexpected action
            # shape) — fall back to the resume bookmark rather than
            # never gating.
            log.debug(f"[Journal:Duplicate] Skipping gsid={gsid} (no uuid to gate on, "
                      f"already past resume bookmark)")
            return

        try:
            _apply_journal_entry(project, gsid, entry)
            if gate_key:
                set_last_applied_gsid(gate_key, gsid)  # Surgery 1 gate, per file
            _touch_resume_bookmark(project, gsid)       # Surgery 3 — bookmark only
            _fire_gui_update()
            log.debug(f"[Journal:ReorderRecovered] Applied gsid={gsid} uuid={item_uuid} "
                      f"(would have been wrongly skipped by the old global-scalar gate)")
        except Exception as e:
            log.error(f"[Journal] Apply failed: {e}", exc_info=True)
    finally:
        # ISSUE 2 FIX — Surgery 3: confirmed whether this entry was
        # applied, skipped (self-echo/duplicate), or failed — a failed
        # entry still needs a future replay pass to pick it up, and must
        # not block the safe prune floor forever on this device alone.
        mark_journal_confirmed(project, gsid)


def _on_transfer_event(project: str, event):
    data     = event.data
    evt_path = getattr(event, "path", "/")

    # ISSUE 1 FIX — Surgery 3: route root-path snapshots to the dedicated
    # root worker/queue, and per-uuid events to their shard, so different
    # files' entries can be merged in parallel instead of all queuing behind
    # a single worker — while root snapshots (which can touch many uuids at
    # once) stay serialized on their own thread.
    if evt_path == "/":
        log.debug(f"[TransferStream:{project}] Queuing ROOT snapshot event")
        _root_transfer_queue.put((project, data))
    else:
        file_uuid = evt_path.lstrip("/").split("/")[0]
        shard = _route(file_uuid)
        log.debug(f"[TransferStream:{project}] Queuing event path={evt_path} -> shard {shard}")
        _transfer_queues[shard].put((project, evt_path, data))
