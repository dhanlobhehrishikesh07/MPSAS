"""
sync_engine.reconciliation
──────────────────────────────
Layer L4 — Orchestration: self-healing consistency pass.

The journal/watcher/janitor pipeline is entirely event-driven: it reacts to
things it was told happened. If a CREATE's journal/transfer entry was ever
lost (a dropped Firebase write, a crash mid-atomic-bundle, a device offline
mid-upload), nothing in the reactive pipeline ever notices. This pass
periodically re-checks ground truth directly: does everything Firebase's
inventory says should exist actually exist on disk, with matching bytes?
Self-throttled to RECONCILE_INTERVAL, and skips anything already mid-apply
(via apply_ops._APPLYING_UUIDS) so it never overlaps a normal replay.
"""
import threading
import time

import debug_logger as log
from .firebase_client import _fb_get
from .inventory import inventory_path, get_local_inventory, _uuid_to_local_path_from_inv
from .utils import _sha256
from .journal import _next_gsid
from .apply_ops import _apply_create_file, _APPLYING_UUIDS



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

_RECONCILE_VERIFIED: dict[str, dict[str, tuple]] = {}

# SURGERY (Issue: concurrent-write race, same family as inventory.py's
# disk-serialization race and watcher.py's _watchers race): _RECONCILE_LAST_RUN
# and _RECONCILE_VERIFIED were plain dicts with NO lock at all. Today this is
# only safe because Janitor happens to call run_reconciliation() for one
# project at a time, serially, on a single thread — but that's an accident of
# today's scheduling, not a guarantee. The natural throughput optimization of
# parallelizing Janitor across projects would silently re-introduce the exact
# same "dictionary changed size during iteration" failure class. One lock,
# guarding every touch (including the full-dict prune loop), closes that
# window permanently regardless of how Janitor is scheduled in the future.
_reconcile_state_lock = threading.Lock()

def _reconcile_cache_get(project: str, file_uuid: str):
    with _reconcile_state_lock:
        return _RECONCILE_VERIFIED.get(project, {}).get(file_uuid)

def _reconcile_cache_set(project: str, file_uuid: str, mtime: float, size: int):
    with _reconcile_state_lock:
        _RECONCILE_VERIFIED.setdefault(project, {})[file_uuid] = (mtime, size)

def _reconcile_cache_clear(project: str, file_uuid: str):
    with _reconcile_state_lock:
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
    with _reconcile_state_lock:
        last = _RECONCILE_LAST_RUN.get(project, 0.0)
        if now - last < RECONCILE_INTERVAL:
            log.debug(f"[Reconcile] Throttled for '{project}' "
                      f"({RECONCILE_INTERVAL - (now - last):.0f}s remaining)")
            return
        _RECONCILE_LAST_RUN[project] = now

    log.info(f"[Reconcile] Running for project: {project}")

    remote_inv = _fb_get(inventory_path(project))
    if not remote_inv or not isinstance(remote_inv, dict):
        log.debug(f"[Reconcile] '{project}': no remote inventory found — nothing to check")
        return

    remote_files = remote_inv.get("files", {})
    if not isinstance(remote_files, dict) or not remote_files:
        log.debug(f"[Reconcile] '{project}': remote inventory has no files — nothing to check")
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
                log.error(f"[Reconcile] Re-apply failed for {file_uuid}: {e}", exc_info=True)

    # Prune cache entries for uuids that no longer appear in Firebase's
    # inventory at all (deleted files) — keeps the cache bounded over a
    # long-running process instead of growing forever.
    with _reconcile_state_lock:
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

