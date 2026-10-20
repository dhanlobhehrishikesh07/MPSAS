"""
sync_engine.apply_ops
────────────────────────
Layer L3 — Receiver-side apply handlers.

These functions turn a journal entry into an actual local filesystem change
on a receiving machine. They deliberately never call sync_ops.py's sender
functions or push new Journal entries — this one-way rule is what prevents
an infinite create→apply→re-create loop between two devices (see FIX 7 in
the original header). File integrity is checked twice: per-chunk (hash
compare after each chunk download) and once for the whole reassembled file;
a whole-file mismatch triggers automatic quarantine and up to
MAX_CORRUPTION_RETRIES retries.

ISSUE 2 FIX: _apply_create_file's secondary duplicate-guard now compares
against state.get_last_applied_gsid(file_uuid) (Surgery 2) instead of the
project-wide journal checkpoint scalar, and waits on a per-folder
"ready" event (Surgery 4b) when its parent folder isn't in local
inventory yet — the folder-before-file race introduced by sharding
Journal events per file_uuid in stream_bridge.py.
"""
import os
import threading
import time
import shutil
import uuid
import hashlib
import queue
from pathlib import Path

import debug_logger as log
from . import transfer_control
from .pending import DESK
from .config import (
    CHUNK_SIZE, RETRY_WAIT_SECONDS,
    MAX_CHUNK_RETRY_ATTEMPTS, CHUNK_RETRY_BASE_DELAY_SECONDS,
    CHUNK_RETRY_MAX_DELAY_SECONDS, STAGING_FILE_SUFFIX,
    DYNAMIC_MAX_LANES,
)
from .utils import _now_ts, _sha256, _get_system_headroom
from .state import (
    PROJECT_SYNC_LOCK, PROJECT_SYNC_STATE,
    _mark_receiver_path, _unmark_receiver_path, _adjust_velocity,
    get_or_create_ready_event, clear_ready_event,
    get_last_applied_gsid, get_or_create_folder_ready_event,
    report_chunk_result, record_file_completed,
)
from .firebase_client import get_device_name
from .drive_client import get_drive_service, drive_download_chunk
from .inventory import (
    get_local_inventory, save_local_inventory, get_inventory_item,
    uuid_to_local_path, uuid_to_local_path_from_meta,
    _uuid_to_local_path_from_inv, _collect_recursive_uuids,
)
from .transfer import mark_transfer_server_done
from .worker_pool import ElasticWorkerPool

# ── Socket batching (download side only — mirrors the original code, which
# only ever throttled this on the receiver's download loop, never on upload).
# socket_counter/socket_lock/BATCH_LIMIT below are extracted verbatim from
# core.py, where they lived as bare module globals right before this section. ──

socket_counter = 0
socket_lock    = threading.Lock()
BATCH_LIMIT    = 200

# ═══════════════════════════════════════════════════════════════════════════
# MultiGate Phase 1, Section 1F — inbound download_pool
# ═══════════════════════════════════════════════════════════════════════════
# Companion: MPSAS_Phase1_Developer_Guide.docx, Section 1F. Roadmap:
# MultiGate_Status_and_Roadmap.docx, Phase 1, Step 3 ("the more urgent
# half, since it's the only completely ungated path today").
#
# Before this section, _apply_create_file_body() spawned one bare,
# completely unbounded threading.Thread(target=_download_file_chunks,
# ...) per incoming file (apply_ops.py:256 in the pre-1F source) — the
# exact "zero concurrency gate of any kind" gap MultiGate_Status_and_
# Roadmap.docx §1.2 names as the single highest-priority remaining item.
# A burst of N simultaneous inbound CREATE journal entries meant N raw
# OS threads, unconditionally, no matter how many were already running.
#
# DOWNLOAD_POOL below closes HALF of that gap: the per-FILE dispatch —
# one persistent, live-resizable sync_engine.worker_pool.ElasticWorkerPool
# in place of the old unbounded threading.Thread-per-file. Unlike
# TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE, this pool never had a
# pre-Phase-1 semaphore-shaped call site to stay backward compatible
# with — this module never used a semaphore at all — so it goes straight
# to submit(), no acquire()/release()/`with:` shim needed (see
# worker_pool.py's own module docstring, "Two independent gating
# surfaces", for that explicit call-out).
#
# [Section 1I — post-1F correction] DOWNLOAD_POOL on its own did NOT
# fully close the roadmap's "inbound has zero concurrency gate" gap, and
# the original text of this comment (through v25.8E) incorrectly claimed
# it did. The gap was real at two separate levels of this code, and 1F
# only closed one of them:
#   1. Per-FILE dispatch (_apply_create_file_body -> _download_file_chunks)
#      — closed by 1F, above. DOWNLOAD_POOL bounds how many files are
#      being downloaded at once.
#   2. Per-CHUNK dispatch, *inside* _download_file_chunks — NOT touched
#      by 1F. That function (the single task body one DOWNLOAD_POOL
#      worker runs) still opened its own private
#      `ThreadPoolExecutor(max_workers=5)` for every batch of ready
#      chunks — a second, completely independent burst of raw OS
#      threads, gated by nothing, that a DOWNLOAD_POOL limit of even 1
#      does not constrain. Verified directly: with DOWNLOAD_POOL resized
#      to limit=1, a single 20-chunk file still produced 5 concurrent
#      raw chunk-download threads. This is the exact "5 raw OS threads
#      per unit of work, unconditionally" shape Section 1E closed on the
#      outbound side (sync_ops.py) — 1F never applied the equivalent fix
#      at the chunk level on the inbound side, it only fixed the
#      file-level wrapper around it.
#
# DOWNLOAD_CHUNK_POOL (below, Section 1I) is the second, independent
# ElasticWorkerPool that closes gap #2 — see its own block comment.
#
# JUDGMENT CALL — lives in apply_ops.py's own module, not state.py.
# The guide explicitly leaves this open ("decide and document which,
# matching the L1-ownership convention noted in state.py's own
# docstring"). TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE live in
# state.py because state.py is L1 and BOTH sync_ops.py (submits) AND
# throttle_monitor.py (resizes) need to reach them, with neither
# importing the other. DOWNLOAD_POOL's two callers are apply_ops.py
# (submits, this section) and throttle_monitor.py (resizes — landed in
# Section 1G, v25.8D) — same shape, but state.py cannot be the home this
# time: throttle_monitor.py already imports FROM state.py (LOCAL_GATES,
# resize_transfer_semaphore, ...), so state.py importing throttle_
# monitor.get_gate4_limit() at DOWNLOAD_POOL's own construction time
# would be a genuine import cycle, not just an awkward one. apply_ops.py
# has no such problem: throttle_monitor.py does not import apply_ops.py
# (confirmed by grep), and sync_engine/__init__.py's own import order
# already loads throttle_monitor.py before apply_ops.py, so `from
# .throttle_monitor import get_gate4_limit` below resolves against an
# already-fully-loaded module on every real startup path. When Section
# 1G adds throttle_monitor.py's resize call for this pool, it should
# import DOWNLOAD_POOL (or a resize_download_pool() wrapper) FROM
# apply_ops.py — not the other way around — to keep this a one-way
# edge (apply_ops -> throttle_monitor), the same shape sync_ops.py
# already has with state.py's resize functions.
#
# [Section 1G — DONE] Landed: resize_download_pool() below, imported
# lazily from throttle_monitor.py's _run_tick() every tick, exactly the
# one-way shape described above. See throttle_monitor.py's own Section
# 1G block comment for the resize call site.

def _initial_download_pool_limit() -> int:
    """Roadmap Phase 1, Step 3: "size initial value off get_gate4_limit()
    as a rough proxy" — a placeholder, not a dedicated inbound gate
    (Phase 2 decides that once real download-side baseline data exists).
    Defensive try/except: get_gate4_limit() itself already returns
    config.DYNAMIC_MAX_LANES until the monitor's first tick (see that
    function's own docstring in throttle_monitor.py), so falling back to
    that same constant here degrades a startup-ordering surprise into
    "identical starting number, fetched a different way" instead of a
    crash. Per the import-order reasoning in the block comment above,
    this should never actually hit the except branch — kept anyway
    because it costs nothing and this is exactly the kind of assumption
    that's cheap to guard and expensive to debug blind.
    """
    try:
        from .throttle_monitor import get_gate4_limit
        return get_gate4_limit()
    except ImportError as e:
        log.warning(f"[Apply:DownloadPool] could not import get_gate4_limit() "
                    f"at startup ({e}) — falling back to DYNAMIC_MAX_LANES "
                    f"({DYNAMIC_MAX_LANES}) for download_pool's initial size.")
        return DYNAMIC_MAX_LANES


DOWNLOAD_POOL = ElasticWorkerPool("download_pool", _initial_download_pool_limit())
log.info(f"[Apply] DOWNLOAD_POOL (ElasticWorkerPool) initialised with "
         f"{DOWNLOAD_POOL.current_limit} worker(s) — get_gate4_limit() proxy, "
         f"Section 1F. Resized every tick by throttle_monitor.py as of "
         f"Section 1G (see resize_download_pool() below).")


def resize_download_pool(new_limit: int) -> int:
    """[Section 1G] Thin wrapper around DOWNLOAD_POOL.resize(), named and
    shaped to match state.resize_transfer_semaphore() /
    state.resize_large_payload_semaphore() — the same "returns the new
    lane count, never resizes below 1" contract, satisfied here simply
    by forwarding to ElasticWorkerPool.resize() itself (worker_pool.py
    already enforces the max(1, ...) floor internally).

    Exists as a named function — rather than throttle_monitor.py calling
    DOWNLOAD_POOL.resize() directly — purely so Section 1G's import can
    read `from .apply_ops import resize_download_pool`, the same shape
    as its existing `from .state import resize_transfer_semaphore,
    resize_large_payload_semaphore` import, per this module's own
    Section 1F design-decision note above: the edge between these two
    modules must stay one-way (apply_ops -> throttle_monitor), never the
    reverse, to avoid reintroducing the import-cycle risk 1F's
    apply_ops.py-not-state.py placement was specifically chosen to avoid.
    See throttle_monitor.py's Section 1G block for why that import is
    also done lazily (inside _run_tick(), not at module top) rather than
    relying on this one-way shape alone.
    """
    return DOWNLOAD_POOL.resize(new_limit)


# ═══════════════════════════════════════════════════════════════════════════
# MultiGate Phase 1, Section 1I — inbound download_chunk_pool
#   (post-1F correction: closes the gap 1F left open — see the Section 1F
#   block comment above, "[Section 1I — post-1F correction]", for the
#   full "what was wrong and how it was found" account.)
# ═══════════════════════════════════════════════════════════════════════════
# DOWNLOAD_POOL (Section 1F, above) bounds how many FILES download at
# once. It does NOT bound how many CHUNKS download at once — each
# DOWNLOAD_POOL worker, while running _download_file_chunks() for one
# file, used to open its own private `ThreadPoolExecutor(max_workers=5)`
# for every batch of ready chunks, completely independent of any gate.
#
# DOWNLOAD_CHUNK_POOL is a SECOND, independent ElasticWorkerPool — same
# relationship to DOWNLOAD_POOL as LARGE_PAYLOAD_SEMAPHORE has to
# TRANSFER_SEMAPHORE in state.py (Section 1D): two separate pools, two
# separate resize functions, no shared lock, because a shrink of one
# must never block on the other.
#
# JUDGMENT CALL — why a second pool, not just resizing DOWNLOAD_POOL and
# reusing it for chunks too: _download_file_chunks() is itself the task
# body that a DOWNLOAD_POOL worker is currently executing — it already
# occupies one of DOWNLOAD_POOL's own slots while it waits for its
# chunks to finish. If chunk work were submitted back into that SAME
# pool, a DOWNLOAD_POOL at its limit could deadlock: every worker slot
# occupied by a file that is blocked waiting on chunk work that can
# never be scheduled, because no worker slot is free to run it. Two
# independent pools — one for "how many files are in flight," one for
# "how many chunk transfers are in flight, across all of them" — avoids
# this entirely, the same reason 1D gave two pools instead of one
# shared one for small vs. large payloads.
#
# JUDGMENT CALL — initial size: 5, matching the exact hardcoded
# `ThreadPoolExecutor(max_workers=5)` value this pool replaces, so the
# very first tick's behavior (before throttle_monitor.py's resize hook,
# below, gets a chance to run) is identical to pre-1I behavior — no
# startup regression, only "the 5 is now a live, resizable floor instead
# of a permanent hardcoded ceiling."
DOWNLOAD_CHUNK_POOL = ElasticWorkerPool("download_chunk_pool", 5)
log.info("[Apply] DOWNLOAD_CHUNK_POOL (ElasticWorkerPool) initialised with "
         "5 worker(s) — matches the old ThreadPoolExecutor(max_workers=5) "
         "starting point, Section 1I. Resized every tick by "
         "throttle_monitor.py (see resize_download_chunk_pool() below).")


def resize_download_chunk_pool(new_limit: int) -> int:
    """[Section 1I] Thin wrapper around DOWNLOAD_CHUNK_POOL.resize() —
    same named-wrapper shape as resize_download_pool() immediately
    above, for the same reason: throttle_monitor.py's tick imports this
    by name (`from .apply_ops import resize_download_chunk_pool`),
    keeping the one-way edge (apply_ops -> throttle_monitor) that
    Section 1F's design-decision note established. Never resizes below
    1 (ElasticWorkerPool.resize() enforces this internally already).
    """
    return DOWNLOAD_CHUNK_POOL.resize(new_limit)


def _apply_create_folder(project: str, folder_uuid: str, meta: dict):
    log.debug(f"[Apply:CREATE_FOLDER] project={project} uuid={folder_uuid} "
              f"name={meta.get('name')!r} parent={meta.get('parent_id')}")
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
            log.debug(f"[Apply:Guard] {file_uuid} already in-flight — guard denied")
            return False
        _APPLYING_UUIDS.add(file_uuid)
        log.debug(f"[Apply:Guard] {file_uuid} guard acquired "
                  f"({len(_APPLYING_UUIDS)} apply(ies) in flight)")
        return True

def _finish_apply(file_uuid: str):
    with _APPLYING_UUIDS_LOCK:
        _APPLYING_UUIDS.discard(file_uuid)
        log.debug(f"[Apply:Guard] {file_uuid} guard released "
                  f"({len(_APPLYING_UUIDS)} apply(ies) remaining)")


def _staging_path(local_path: Path) -> Path:
    """[v25.7E] Section 2.1's staging filename: append STAGING_FILE_SUFFIX
    to the FULL final name (not a swapped extension) so the ghost shell,
    every chunk write, and the whole-file checksum all happen under a name
    that can never collide with — or be mistaken by another process for —
    the real file, regardless of the real file's own extension.
    """
    return local_path.with_name(local_path.name + STAGING_FILE_SUFFIX)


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
    log.debug(f"[Apply:CREATE] project={project} uuid={file_uuid} gsid={gsid} "
              f"name={meta.get('name')!r}")
    current_inv  = get_local_inventory(project)

    # ISSUE 2 FIX — Surgery 2: this secondary create-file guard ran the
    # same flawed global-scalar comparison the live stream path had
    # (checkpoint is project-wide, not per-file). Switched to the same
    # per-uuid gate as Surgery 1/2 elsewhere — a file's fate depends only
    # on its own gsid history, never on how far an unrelated file's entry
    # happened to push the project-wide checkpoint forward.
    existing_meta = current_inv.get("files", {}).get(file_uuid)
    if existing_meta and gsid <= get_last_applied_gsid(file_uuid):
        log.debug(f"[Journal:Duplicate] Older/duplicate GSID for {file_uuid}. Ignoring.")
        return

    # ISSUE 2 FIX — Surgery 4b: sharding Journal events by file_uuid (see
    # stream_bridge.py) means this file's CREATE and its parent folder's
    # CREATE_FOLDER can land on different shards and run concurrently.
    # Only wait when the parent genuinely isn't in local inventory yet —
    # an unconditional wait would slow down the overwhelmingly common case
    # where the folder already exists.
    parent_uuid = meta.get("parent_id", "root")
    if parent_uuid and parent_uuid != "root" and parent_uuid not in current_inv.get("folders", {}):
        log.debug(f"[Apply:CREATE] Parent folder {parent_uuid} not yet local for {file_uuid} "
                  f"— waiting up to {RETRY_WAIT_SECONDS}s on its folder-ready event "
                  f"(Issue 2, Surgery 4b) ...")
        became_ready = get_or_create_folder_ready_event(parent_uuid).wait(timeout=RETRY_WAIT_SECONDS)
        if became_ready:
            current_inv = get_local_inventory(project)  # re-fetch — folder worker just wrote it
            log.debug(f"[Apply:CREATE] Parent folder {parent_uuid} became ready for {file_uuid}")
        else:
            log.warning(f"[Apply:CREATE] Timed out waiting for parent folder {parent_uuid} "
                        f"({file_uuid}) — proceeding anyway; path resolution below may fail and "
                        f"will be caught by a future reconciliation pass rather than left silent.")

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
        log.warning(f"[Apply:Ghost] Could not resolve local path for uuid={file_uuid} "
                    f"— parent folder likely missing from inventory. Aborting.")
        return False

    # [v25.7E, Section 2.1] Receiver-side structural elimination: the ghost
    # shell is pre-allocated under a STAGING name, never the real final
    # name, for the entire download duration. The real filename appears
    # only via the atomic os.replace() in _download_file_chunks, after the
    # whole-file checksum verifies — closing the "half-written file
    # visible under its real name" exposure identified alongside the
    # sender-side chunk-read race.
    staging_path = _staging_path(local_path)

    # FIX 1/3: Register the STAGING path BEFORE touching disk so watcher
    # events for it are suppressed. The real local_path is intentionally
    # NOT marked here — nothing is written under it yet, so there is
    # nothing for the watcher to see. It gets its own brief mark around
    # the atomic rename in _download_file_chunks.
    _mark_receiver_path(staging_path)

    try:
        local_path.parent.mkdir(parents=True, exist_ok=True)
        if not staging_path.exists():
            with open(staging_path, "wb") as f:
                if file_meta["size_bytes"] > 0:
                    f.seek(file_meta["size_bytes"] - 1)
                    f.write(b"\0")
            log.debug(f"[Apply:Ghost] Pre-allocated {file_meta['size_bytes']}B staging "
                      f"shell at {staging_path}")
    except Exception as e:
        log.error(f"[Apply:Ghost] Shell failed: {e}", exc_info=True)
        _unmark_receiver_path(staging_path)
        return False

    # ISSUE 1 FIX — Surgery 1: create the ready-event now, BEFORE the download
    # thread starts, so there is never a window where the thread could ask
    # for an event that doesn't exist yet. get_or_create_ready_event() is
    # idempotent — the worker in stream_bridge.py will just find and .set()
    # this same Event object later once the Transfer entry actually merges.
    get_or_create_ready_event(file_uuid)

    # [Section 1F] Submitted through DOWNLOAD_POOL instead of a bare
    # threading.Thread(...).start() — see this module's Section 1F block
    # above. get_or_create_ready_event(file_uuid) two lines up already
    # ran before this point, so the "ready-event exists before the
    # download work is scheduled" ordering guarantee (Surgery 1) holds
    # exactly as it did with the raw thread: submit() enqueues the work
    # but never blocks or reorders relative to the caller, so there is
    # still no window where the event could be asked for before it
    # exists. A pool queueing delay (all workers busy) only delays when
    # _download_file_chunks itself starts running — it cannot reopen the
    # race, since the event was already created before this call.
    log.info(f"[Apply:CREATE] Submitting download for {local_path.name} "
             f"({file_meta['total_chunks']} chunk(s), uuid={file_uuid}, "
             f"staging={staging_path.name}) to download_pool "
             f"(current_limit={DOWNLOAD_POOL.current_limit})")
    # Task 6B: record the accepted work on the pending desk; it is removed when
    # the download ends for any reason except an engine stop.
    _pend_id = f"download:{project}:{file_uuid}"
    DESK.add(_pend_id, "download", project, file_uuid=file_uuid, gsid=gsid,
             name=local_path.name)
    accepted = DOWNLOAD_POOL.submit(
        _download_file_chunks,
        project, file_uuid, staging_path, local_path,
        file_meta["total_chunks"], file_meta["checksum"], gsid, meta,
    )
    if not accepted:
        # Task 6A: the pool is closed because the engine is stopping. Return
        # False so the caller releases the apply-in-progress guard (see this
        # function's docstring), undo what was set up above, and leave the
        # staging shell on disk: the next attempt reuses it.
        log.warning(f"[Apply:CREATE] Engine is stopping: download of {local_path.name} "
                    f"(uuid={file_uuid}) was NOT started")
        # Delayed unmark, same reason as the normal finally: the shell was
        # just created and its watchdog event may still be pending.
        threading.Timer(3.0, _unmark_receiver_path, args=(staging_path,)).start()
        clear_ready_event(file_uuid)
        DESK.set_reason(_pend_id, "refused_closing")
        return False
    return True


def release_dropped_download(project, file_uuid, staging_path, local_path, *rest):
    """Task 6A: undo what _apply_create_file set up for a download task that
    was removed from DOWNLOAD_POOL's queue before it started (engine stop).
    Without this the apply-in-progress guard, the ready event and the
    receiver mark would stay set, and the file could never be fetched again
    in this process. The staging shell stays on disk for the next attempt."""
    threading.Timer(3.0, _unmark_receiver_path, args=(staging_path,)).start()
    clear_ready_event(file_uuid)
    _finish_apply(file_uuid)
    DESK.set_reason(f"download:{project}:{file_uuid}", "not_started")
    log.warning(f"[Apply:CREATE] Download of {Path(str(local_path)).name} (uuid={file_uuid}) "
                f"never started (engine stopping); guards released")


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
                                          staging_path: Path, local_path: Path,
                                          gsid: str, origin_meta: dict) -> bool:
    """
    Called when a fully-downloaded file fails its final whole-file hash
    check. [v25.7E, Section 2.1] Corruption handling is now a simple
    delete, not a move-off-the-real-path quarantine: the whole-file
    checksum runs on staging_path, BEFORE the atomic os.replace() into
    local_path — so on this path local_path's real name was never
    touched, and there is nothing under it to quarantine. Deletes the
    wrong-content .mpsas-part leftover, clears the local inventory entry
    for this uuid (so it reads as "missing" rather than "silently wrong"
    if anything inspects state before the retry lands), and re-runs the
    apply pipeline from scratch — up to MAX_CORRUPTION_RETRIES times —
    before giving up and leaving the gap for the reconciliation pass
    (FIX 12) to catch on its next cycle.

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
        if staging_path.exists():
            os.remove(staging_path)
        log.warning(f"[Download:Quarantine] Corrupted staging leftover "
                    f"'{staging_path.name}' for '{local_path.name}' deleted — "
                    f"the real filename was never written to (Section 2.1 "
                    f"structural elimination), so no move-off-the-real-path "
                    f"step is needed.")
    except Exception as e:
        log.error(f"[Download:Quarantine] Failed to remove staging leftover "
                  f"{staging_path}: {e}")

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


def _write_chunk_with_backoff(local_path: Path, chunk_bytes: bytes,
                               chunk_index: int, file_uuid: str) -> bool:
    """[6C] Bounded exponential backoff with an explicit give-up state for
    the local chunk-write leg of a download.

    Root cause this replaces (guide 6C.1): the pre-fix write path had no
    bound on retry attempts and no check for whether the local target's
    parent directory still existed before each attempt — deleting the
    destination folder mid-transfer put one chunk into a retry loop that
    ran for 7+ minutes straight, every 1-2s, with no backoff and no exit
    condition, each attempt also reporting its own ok=False sample into
    the disk_io Gate's rolling window (degrading that Gate's own readings
    during a concurrent large-payload test).

    This is the standard circuit-breaker pattern (Hystrix / resilience4j /
    AWS SDK retry policies): a bounded, provably-terminating retry
    schedule instead of an open-ended loop, called from download_worker
    once per chunk instead of being re-discovered by the outer
    _download_file_chunks scan loop on every pass.

    Terminates by construction (guide 6C.3):
      - the for-loop's range(1, MAX_CHUNK_RETRY_ATTEMPTS + 1) is a fixed,
        finite upper bound;
      - os.path.isdir(parent_dir) is checked before each attempt, so a
        confirmed-permanent condition ("the destination is gone") exits
        immediately on a single check instead of being rediscovered by
        catching the same FileNotFoundError over and over;
      - delay = min(cap, base * 2**(attempt-1)) is the textbook
        doubling-with-cap backoff schedule, so worst-case time spent
        retrying one chunk before giving up is bounded and small;
      - report_chunk_result("disk_io", ...) is called exactly ONCE per
        chunk's final outcome (success, or the single abandon), never
        once per attempt — this is what keeps a retry storm from
        polluting the very Gate window it's supposed to be protecting.

    CAUTION (guide 6C.3): this does not change what counts as a permanent
    local-file error, only how it's handled. A transient FileNotFoundError
    (e.g. a brief race with folder creation) still gets its full
    MAX_CHUNK_RETRY_ATTEMPTS budget — the isdir() fast-path only
    short-circuits when the parent directory itself is confirmed gone,
    not on the first raw FileNotFoundError. A legitimately transient race
    deserves its retries.
    """
    parent_dir = os.path.dirname(local_path)

    for attempt in range(1, MAX_CHUNK_RETRY_ATTEMPTS + 1):
        if not os.path.isdir(parent_dir):
            # The destination was removed out from under us — this is not
            # a transient error, it will never succeed. Fail fast, once.
            log.error(f"[Download:Abandoned] Chunk {chunk_index} for "
                      f"{os.path.basename(local_path)}: parent directory "
                      f"gone — target permanently unwritable, giving up "
                      f"after {attempt - 1} attempt(s)")
            report_chunk_result("disk_io", False, 0.0)  # exactly ONE
            # failure reported, not one per retry
            return False

        try:
            t0 = time.monotonic()
            with open(local_path, "r+b") as f:
                f.seek(chunk_index * CHUNK_SIZE)
                f.write(chunk_bytes)
            write_latency_ms = (time.monotonic() - t0) * 1000.0
            report_chunk_result("disk_io", True, write_latency_ms)
            log.debug(f"[Download:Chunk-{chunk_index}] Written OK "
                      f"({len(chunk_bytes)}B, attempt {attempt})")
            return True
        except FileNotFoundError:
            if attempt == MAX_CHUNK_RETRY_ATTEMPTS:
                log.error(f"[Download:Abandoned] Chunk {chunk_index} for "
                          f"{os.path.basename(local_path)}: gave up after "
                          f"{MAX_CHUNK_RETRY_ATTEMPTS} attempts — target "
                          f"file never appeared")
                report_chunk_result("disk_io", False, 0.0)
                return False
            delay = min(CHUNK_RETRY_MAX_DELAY_SECONDS,
                        CHUNK_RETRY_BASE_DELAY_SECONDS * (2 ** (attempt - 1)))
            log.warning(f"[Download:Retry] Chunk {chunk_index} for "
                        f"{os.path.basename(local_path)}: attempt "
                        f"{attempt}/{MAX_CHUNK_RETRY_ATTEMPTS} failed, "
                        f"retrying in {delay:.1f}s")
            time.sleep(delay)
        except Exception as e:
            # Non-FileNotFoundError local write failures (permissions,
            # disk full, etc.) are still real errors — report exactly one
            # failure and stop, same single-report contract as the
            # give-up paths above, rather than falling through to a bare
            # unbounded retry of an error class 6C never analyzed.
            write_latency_ms = (time.monotonic() - t0) * 1000.0
            log.error(f"[Download:WriteError] Chunk {chunk_index}: {e}", exc_info=True)
            report_chunk_result("disk_io", False, write_latency_ms)
            return False

    return False  # unreachable, defensive


def _download_file_chunks(project: str, file_uuid: str, staging_path: Path,
                            local_path: Path, total_chunks: int, expected_hash: str,
                            gsid: str, origin_meta: dict | None = None):
    """Pipelined Parallel Downloader.
    [v25.7E, Section 2.1] Unchanged internally — every chunk write and the
    whole-file checksum happen against staging_path (the .mpsas-part file),
    never local_path (the real, final name). local_path is only used at
    the very end: a single atomic os.replace(staging_path, local_path)
    after the whole-file checksum passes reveals the real filename for the
    first time. On any failure path (timeout, hash mismatch), local_path
    is never touched at all.
    FIX 1/3: Unmarks the receiver path(s) on completion so watcher can
    resume tracking the file (e.g. for future local edits that should be
    synced).
    FIX 11: origin_meta (the raw journal meta) is threaded through so that a
    final hash-mismatch can trigger a clean, bounded re-apply instead of
    silently leaving corrupted bytes on disk.
    """
    if origin_meta is None:
        origin_meta = {}
    global socket_counter
    downloaded_count  = 0
    processed_indices: set[int] = set()
    # [6C] Indices _write_chunk_with_backoff has already given up on for
    # good (permanently-gone parent dir, or MAX_CHUNK_RETRY_ATTEMPTS
    # exhausted). Section 6C's own stated goal is "fail fast and once,
    # never retry indefinitely" — bounding retries *within* one
    # download_worker call is necessary but not sufficient for that on
    # its own, since without this set the outer scan loop below would
    # simply re-dispatch the same permanently-unwritable chunk again on
    # its next poll_interval pass, re-reporting a fresh disk_io failure
    # every 0.2-0.5s for the rest of this file's MAX_DOWNLOAD_WAIT budget.
    # Tracking abandoned indices here — alongside processed_indices, same
    # lifetime, same scope — is what makes "once" actually mean once.
    abandoned_indices: set[int] = set()
    _abandoned_lock    = threading.Lock()
    start_time        = time.time()
    MAX_DOWNLOAD_WAIT = 20 * 60  # 20 minutes
    # FIX 12: tracks whether a corruption-triggered retry started a new
    # download thread that has taken over ownership of the _APPLYING_UUIDS
    # guard for this file_uuid — if so, THIS call's finally must not release it.
    retry_started = False
    interrupted = False     # task 6B: True only when an engine stop ended this download
    _pend_id = f"download:{project}:{file_uuid}"

    log.debug(f"[Download] Starting pipelined download for {local_path.name} "
              f"({total_chunks} chunk(s), expected_hash={expected_hash[:12]}..., "
              f"staging={staging_path.name})")

    try:
        while downloaded_count < total_chunks:
            if time.time() - start_time > MAX_DOWNLOAD_WAIT:
                log.warning(f"[Download:Timeout] {local_path.name} gave up after 20 min "
                            f"({downloaded_count}/{total_chunks} chunks).")
                return

            if transfer_control.ABORT.is_set():
                # Task 6A: the engine is stopping (hard stage of a drain).
                # Leave the staging file as it is (no quarantine, no delete)
                # so the next start reuses it; the finally below still runs.
                log.warning(f"[Download:Interrupted] {local_path.name} stopped by engine stop "
                            f"({downloaded_count}/{total_chunks} chunks); staging file kept")
                interrupted = True
                DESK.set_reason(_pend_id, "interrupted")
                return

            ready_to_download = []
            have_entry        = False

            with PROJECT_SYNC_LOCK:
                transfer_root = PROJECT_SYNC_STATE.get(project, {}).get("transfer", {})
                have_entry    = file_uuid in transfer_root

                if have_entry:
                    entry     = transfer_root.get(file_uuid, {})
                    chunk_map = entry.get("chunks", {})

                    if isinstance(chunk_map, list):
                        chunk_map = {str(i): v for i, v in enumerate(chunk_map) if v is not None}

                    for idx_str, info in list(chunk_map.items()):
                        idx = int(idx_str)
                        if (idx not in processed_indices
                                and idx not in abandoned_indices  # [6C]
                                and info.get("status") == "READY"):
                            ready_to_download.append((idx, info.get("gdrive_id"), info.get("hash")))

            # ISSUE 1 FIX — Surgery 1: the entry not being here YET is not
            # proof it's never coming — it may just mean the single (or now
            # sharded) merge worker hasn't caught up under a burst. Instead
            # of guessing from one dict-membership check, wait on the
            # per-file_uuid ready-event that stream_bridge.py's worker sets
            # the instant it finishes merging this entry. The wait is
            # bounded (RETRY_WAIT_SECONDS) so a genuinely-missing entry
            # (e.g. the file really was deleted mid-transfer) still produces
            # a real, logged abort instead of hanging forever — it just no
            # longer aborts on lucky-but-wrong timing.
            # NOTE: this must happen OUTSIDE the PROJECT_SYNC_LOCK block
            # above — the merge worker needs that same lock to write the
            # entry we're waiting for, so waiting while holding it would
            # deadlock the very thing we're waiting on.
            if not have_entry:
                if downloaded_count >= total_chunks:
                    break
                ready_event = get_or_create_ready_event(file_uuid)
                if not ready_event.wait(timeout=RETRY_WAIT_SECONDS):
                    log.warning(f"[Download:Abort] {file_uuid} entry never arrived after "
                                f"{RETRY_WAIT_SECONDS}s wait ({downloaded_count}/{total_chunks} "
                                f"chunks) — giving up.")
                    return
                log.debug(f"[Download] {file_uuid} entry became ready — resuming chunk scan")
                continue

            if ready_to_download:
                log.debug(f"[Download] {len(ready_to_download)} chunk(s) ready — "
                          f"dispatching batch for {local_path.name}")

                def download_worker(idx, g_id, c_hash):
                    # [6B] Split each chunk's own timing by physical
                    # RESOURCE, not by transfer direction — see
                    # throttle_monitor.py module docstring, JUDGMENT CALL
                    # 2, for the bug this closes: routing 100% of download
                    # latency into "disk_io" starved the bandwidth Gate of
                    # samples on a download-heavy device (CHANGES_v25.6A.md
                    # / 6B.1). The network fetch leg now reports into
                    # "bandwidth" and the local write leg reports into
                    # "disk_io", in BOTH directions — a Gate representing
                    # a physical resource is now fed by every event that
                    # actually touches that resource.
                    t_net_start = time.monotonic()
                    dl_service = get_drive_service()
                    if not dl_service:
                        log.warning(f"[Download:Chunk-{idx}] No Drive service available")
                        report_chunk_result("bandwidth", False, (time.monotonic() - t_net_start) * 1000.0)
                        return None
                    chunk_bytes = drive_download_chunk(dl_service, g_id)
                    net_latency_ms = (time.monotonic() - t_net_start) * 1000.0
                    if chunk_bytes is None:
                        log.warning(f"[Download:Chunk-{idx}] Empty/failed download for gdrive_id={g_id}")
                        report_chunk_result("bandwidth", False, net_latency_ms)
                        return None
                    actual_c_hash = hashlib.sha256(chunk_bytes).hexdigest()
                    if actual_c_hash != c_hash:
                        log.warning(f"[Download:Corrupt] Chunk {idx} hash mismatch — will retry.")
                        report_chunk_result("bandwidth", False, net_latency_ms)
                        return None
                    # network leg succeeded — report it now, as its own
                    # sample, before attempting the separate local write.
                    report_chunk_result("bandwidth", True, net_latency_ms)
                    # [6C] Local write leg now goes through a bounded
                    # exponential-backoff circuit breaker instead of a
                    # bare try/except — a chunk whose parent directory has
                    # permanently disappeared fails fast and reports
                    # exactly once, rather than being silently re-queued
                    # by the outer _download_file_chunks scan loop on
                    # every pass (the unbounded-retry bug fixed in
                    # CHANGES_v25.6C.md / guide 6C).
                    # [v25.7E] Writes go to staging_path — the ghost shell
                    # lives under the .mpsas-part name for the entire
                    # download, never under local_path's real name.
                    if _write_chunk_with_backoff(staging_path, chunk_bytes, idx, file_uuid):
                        return idx
                    # [6C] Write leg gave up for good (see docstring above
                    # _write_chunk_with_backoff) — this chunk already had
                    # its exactly-one failure report; record it as
                    # abandoned so the scan loop stops re-selecting it.
                    with _abandoned_lock:
                        abandoned_indices.add(idx)
                    return None

                # [Section 1I] Route this batch's chunk work through the
                # persistent, gate-resizable DOWNLOAD_CHUNK_POOL instead of
                # a fresh `ThreadPoolExecutor(max_workers=5)` per batch (5
                # new OS threads, every batch, every file, unconditionally
                # — the exact per-unit-of-work thread explosion Section 1E
                # already closed on the outbound side). Concurrency is now
                # bounded by DOWNLOAD_CHUNK_POOL.current_limit, shared
                # across every chunk from every file currently downloading
                # through this pool, not by a fixed max_workers=5
                # re-created fresh per batch.
                #
                # ElasticWorkerPool.submit() is fire-and-forget (queue, not
                # a Future) — same reason sync_ops.py's _upload_file_chunks
                # (1E) uses a plain queue.Queue for completion signalling
                # instead of as_completed(futures): this call blocks on
                # chunk_done.get() exactly len(ready_to_download) times,
                # matching the old as_completed(futures) loop's net effect
                # for the caller — this batch does not proceed until every
                # chunk in it has been attempted exactly once.
                chunk_done: queue.Queue = queue.Queue()

                def _dispatch_chunk(idx, g_id, c_hash):
                    # Task 6A: ALWAYS reports to chunk_done (this batch waits
                    # for every chunk). After the hard stage the chunk fails
                    # fast (None = not downloaded) instead of starting a call.
                    if transfer_control.ABORT.is_set():
                        chunk_done.put(None)
                        return
                    try:
                        res = download_worker(idx, g_id, c_hash)
                    except Exception as e:
                        log.error(f"[Download] chunk {idx} of {local_path.name} raised: {e}",
                                  exc_info=True)
                        res = None
                    chunk_done.put(res)
                    transfer_control.note_progress()

                for i, g, h in ready_to_download:
                    DOWNLOAD_CHUNK_POOL.submit(_dispatch_chunk, i, g, h)
                for _ in range(len(ready_to_download)):
                    res = chunk_done.get()
                    if res is not None:
                        processed_indices.add(res)
                        downloaded_count += 1

            if downloaded_count < total_chunks:
                headroom      = _get_system_headroom()
                poll_interval = 0.2 if headroom > 0.5 else 0.5
                time.sleep(poll_interval)

        # Final Verification — [v25.7E] runs against staging_path, BEFORE
        # the real filename is ever revealed (guide 2.1: "verified before
        # file is visible under real name (receiver)").
        if downloaded_count == total_chunks:
            actual_hash = _sha256(staging_path)
            if actual_hash == expected_hash:
                # [v25.7E] Checksum passed — this is the ONE place the real
                # filename appears. Brief mark on local_path too: the
                # os.replace() itself fires a watchdog event on the real
                # name, and that event must be suppressed the same way the
                # staging writes were.
                _mark_receiver_path(local_path)
                try:
                    os.replace(str(staging_path), str(local_path))
                    log.info(f"[Download:Success] {local_path.name} "
                             f"(atomic rename from staging complete)")
                except OSError as e:
                    log.error(f"[Download:FAIL] Atomic rename "
                              f"{staging_path.name} -> {local_path.name} failed: {e}",
                              exc_info=True)
                    _unmark_receiver_path(local_path)
                    _adjust_velocity(False)
                    return
                mark_transfer_server_done(project, file_uuid, get_device_name())
                _adjust_velocity(True)
                # [MultiGate Section 4A.3] feed the rolling throughput-floor
                # tracker — live in this release: throttle_monitor.py's
                # _run_tick() reads this every tick (start_monitor() runs
                # by default from threads.py:81).
                try:
                    byte_count = local_path.stat().st_size
                except OSError:
                    byte_count = 0
                record_file_completed(chunk_count=total_chunks, byte_count=byte_count)
                with _corruption_retry_lock:
                    _corruption_retry_counts.pop(file_uuid, None)
            else:
                log.error(f"[Download:FAIL] Final hash mismatch for {local_path.name} "
                          f"(staging={staging_path.name})! "
                          f"expected={expected_hash[:12]} got={actual_hash[:12]}")
                _adjust_velocity(False)
                # FIX 11 / [v25.7E]: don't leave wrong bytes silently in
                # place — quarantine (now just: delete the staging
                # leftover, since the real name was never touched) and
                # auto-retry instead of just logging and stopping.
                retry_started = _quarantine_and_retry_corrupted_file(
                    project, file_uuid, staging_path, local_path, gsid, origin_meta
                )

            with socket_lock:
                socket_counter += 1
                if socket_counter >= BATCH_LIMIT:
                    time.sleep(0.1)
                    socket_counter = 0

    finally:
        # FIX 1/3: Always unmark so future local edits to this file are
        # tracked. Use a small delay so the final write event is already
        # consumed by watchdog. [v25.7E] Both the staging path (writes)
        # and the real local_path (the brief rename event, if reached) are
        # unmarked — the guide's Section 7 note explicitly warns against
        # dropping this guard for RENAME/MOVE/DELETE paths elsewhere, so
        # both marks are cleared explicitly rather than assumed away.
        threading.Timer(3.0, _unmark_receiver_path, args=(staging_path,)).start()
        threading.Timer(3.0, _unmark_receiver_path, args=(local_path,)).start()
        # FIX 12: only release the apply-in-progress guard if a retry didn't
        # just take over ownership of it for a new download thread.
        if not interrupted and not retry_started:
            DESK.done(_pend_id)
        if not retry_started:
            _finish_apply(file_uuid)
            # ISSUE 1 FIX — Surgery 1: drop this file_uuid's ready-event once
            # this attempt is truly done (success or final abort) so the
            # registry doesn't grow unbounded across a long session. If a
            # retry just started, it owns a fresh attempt for the same
            # file_uuid and will clear the event itself when IT finishes —
            # clearing it here too would risk racing a brand-new waiter that
            # the retry's own thread just started waiting on.
            clear_ready_event(file_uuid)


def _apply_move(project: str, item_uuid: str, meta: dict):
    """
    FIX 7: Apply MOVE locally without calling sync_move.
    sync_move is the sender-side function — it also pushes to Firebase,
    which would cause duplicate journal entries when called from the receiver.
    Instead, update inventory in RAM directly and do the local os.rename.
    """
    log.debug(f"[Apply:MOVE] project={project} item={item_uuid} -> "
              f"{meta.get('new_parent_uuid')}")
    old_path = uuid_to_local_path(project, item_uuid)

    # Update inventory locally (no Firebase push)
    inv       = get_local_inventory(project)
    item_type = "files" if item_uuid in inv.get("files", {}) else "folders"
    if item_uuid in inv.get(item_type, {}):
        # SURGERY: never mutate a fetched record's field in place — a smart
        # shelf can only see a change (and correctly re-key it) when the
        # record is *reassigned*. Build a new record and reassign it.
        new_meta = dict(inv[item_type][item_uuid])
        new_meta["parent_id"] = meta.get("new_parent_uuid", "root")
        inv[item_type][item_uuid] = new_meta
        save_local_inventory(project, inv)
    else:
        log.warning(f"[Apply:MOVE] {item_uuid} not found in local inventory — "
                    f"filesystem move (if any) will proceed but bookkeeping was skipped")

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
            log.error(f"[Apply:MOVE] {e}", exc_info=True)
        finally:
            threading.Timer(2.0, _unmark_receiver_path, args=(old_path,)).start()
            threading.Timer(2.0, _unmark_receiver_path, args=(new_path,)).start()
    else:
        log.debug(f"[Apply:MOVE] No local filesystem move performed for {item_uuid} "
                  f"(old_path exists={bool(old_path and old_path.exists())}, "
                  f"unchanged={old_path == new_path if old_path and new_path else 'n/a'})")


def _apply_copy(project: str, item_uuid: str, meta: dict):
    log.debug(f"[Apply:COPY] project={project} item={item_uuid} -> new_uuid={meta.get('new_uuid')}")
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
            log.error(f"[Apply:COPY] {e}", exc_info=True)
        finally:
            threading.Timer(2.0, _unmark_receiver_path, args=(new_path,)).start()
    else:
        log.debug(f"[Apply:COPY] No local filesystem copy performed for {item_uuid} "
                  f"(src exists={bool(src_path and src_path.exists())})")


def _apply_delete(project: str, item_uuid: str, meta: dict):
    log.debug(f"[Apply:DELETE] project={project} item={item_uuid} "
              f"recursive={meta.get('recursive', False)}")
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
            log.error(f"[Apply:DELETE] {e}", exc_info=True)
        # No unmark needed — path is gone
    else:
        log.debug(f"[Apply:DELETE] Local path for {item_uuid} not found on disk — "
                  f"only inventory will be cleaned up")

    if is_recursive:
        all_uuids = _collect_recursive_uuids(project, item_uuid)
        log.debug(f"[Apply:DELETE] Pruning {len(all_uuids)} inventory entries "
                  f"under folder {item_uuid}")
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

