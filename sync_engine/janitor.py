"""
sync_engine.janitor
──────────────────────
Layer L4 — Orchestration: periodic cleanup.

Top-level periodic maintenance entry point, called on a timer per project:
reaps stale in-flight upload marks, runs the reconciliation pass, processes
every entry in the Transfer index (timing out stale transfers, and once
every receiver has confirmed COMPLETED, deleting the now-redundant Drive
chunks and pruning the Transfer node), and finally prunes Journal entries
that every currently-registered device has already replayed.
"""
import debug_logger as log
from .config import TRANSFER_TIMEOUT
from .utils import _now_ts
from .state import LIVE_STATE, _reap_stale_sender_marks
from .firebase_client import _fb_get, _fb_set, _fb_delete, get_device_name
from .drive_client import get_drive_service, drive_delete_file
from .journal import journal_path
from .transfer import transfer_path
from .reconciliation import run_reconciliation

def run_janitor(project: str):
    log.info(f"[Janitor] Running for project: {project}")

    # FIX 10: clear any stale in-flight upload marks before anything else,
    # so a crashed/interrupted upload can never permanently block future
    # syncs of that path. Cheap, in-memory, safe to run every cycle.
    try:
        _reap_stale_sender_marks()
    except Exception as e:
        log.warning(f"[Janitor] Stale-mark reap failed: {e}", exc_info=True)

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
        log.debug(f"[Janitor] '{project}': no registered servers — skipping journal prune")
        return

    min_checkpoint = None
    for srv in all_servers:
        chk_path = f"ProjectSync/{project}/checkpoints/{srv}"
        chk      = _fb_get(chk_path)
        if chk and isinstance(chk, str):
            if min_checkpoint is None or chk < min_checkpoint:
                min_checkpoint = chk

    if not min_checkpoint:
        log.debug(f"[Janitor] '{project}': no checkpoints found yet — skipping journal prune")
        return

    journal_data = _fb_get(journal_path(project))
    if not isinstance(journal_data, dict):
        log.debug(f"[Janitor] '{project}': no journal data — skipping prune")
        return

    log.debug(f"[Janitor] '{project}': pruning journal entries older than "
              f"min_checkpoint={min_checkpoint} across {len(all_servers)} device(s)")
    pruned = 0
    for gsid in list(journal_data.keys()):
        if gsid < min_checkpoint:
            try:
                _fb_delete(f"{journal_path(project)}/{gsid}")
                pruned += 1
            except Exception as e:
                log.debug(f"[Janitor] Failed to delete journal entry {gsid}: {e}")

    if pruned:
        log.info(f"[Janitor] Pruned {pruned} journal entries for {project}")
    else:
        log.debug(f"[Janitor] '{project}': nothing to prune this cycle")

