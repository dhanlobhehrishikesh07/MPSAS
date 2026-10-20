"""
sync_engine.lifecycle
─────────────────────
Ordered close, drain and reopen of the five worker pools (task 6A).

Two kinds of pool, closed in two phases so a file that is already running
can always finish:

  top-level pools  SYNC_DISPATCH_POOL, DOWNLOAD_POOL   one task per FILE
  chunk pools      TRANSFER_SEMAPHORE, LARGE_PAYLOAD_SEMAPHORE,
                   DOWNLOAD_CHUNK_POOL                 many tasks per file

A file task submits its chunk tasks to a chunk pool and then waits for
every one of them to report. So the chunk pools must stay open, and must
never drop a queued chunk, while any file task is running.

    1. close_top_level_pools()   no new files; queued ones are returned
    2. drain_top_level()         running files finish (deadline / stall guard)
    3. hard_stage()              ABORT flag: queued chunks fail fast and report
    4. close_all_pools()         chunk pools, then the top-level pools, retired

reopen_pools() undoes all of it so Stop then Start works with the same pool
objects.
"""
import time

import debug_logger as log

from . import transfer_control


def _pools():
    """(top_level_pools, chunk_pools). Looked up at call time so tests can
    replace this function."""
    from .state import TRANSFER_SEMAPHORE, LARGE_PAYLOAD_SEMAPHORE, SYNC_DISPATCH_POOL
    from .apply_ops import DOWNLOAD_POOL, DOWNLOAD_CHUNK_POOL
    return ([SYNC_DISPATCH_POOL, DOWNLOAD_POOL],
            [TRANSFER_SEMAPHORE, LARGE_PAYLOAD_SEMAPHORE, DOWNLOAD_CHUNK_POOL])


def _describe(task) -> str:
    fn, args, _kw = task
    name = getattr(fn, "__name__", str(fn))
    return f"{name}{tuple(str(a)[:40] for a in args[:2])}"


def _release_dropped(task) -> None:
    """Undo the per-file setup of a file task that was removed from a queue
    before it ran (its own cleanup never will). Best effort: a failure here
    is logged and never stops the shutdown."""
    fn, args, kw = task
    name = getattr(fn, "__name__", "")
    try:
        if name == "_upload_file_chunks":
            from . import sync_ops
            sync_ops.release_dropped_upload(*args, **kw)
        elif name == "_download_file_chunks":
            from . import apply_ops
            apply_ops.release_dropped_download(*args, **kw)
    except Exception as e:
        log.error(f"[Lifecycle] could not release a dropped task ({_describe(task)}): {e}",
                  exc_info=True)


def reopen_pools() -> None:
    """Start of an engine run: clear the stop flag and reopen every pool."""
    transfer_control.reset()
    top, chunk = _pools()
    for p in top + chunk:
        p.reopen()


def close_top_level_pools() -> dict:
    """Phase 1. Refuse new file tasks. File tasks that have not started are
    removed and returned ({pool name: [task, ...]}) and logged by name, so a
    dropped file is never silent. Files already running are not touched."""
    top, _ = _pools()
    dropped = {}
    for p in top:
        tasks = p.close(drop_queued=True)
        dropped[p.name] = tasks
        for t in tasks:
            _release_dropped(t)
        if tasks:
            log.warning(f"[Lifecycle] {p.name}: {len(tasks)} file task(s) had not started and were "
                        f"removed: {[_describe(t) for t in tasks[:10]]}")
    return dropped


def _top_busy() -> int:
    top, _ = _pools()
    return sum(p.active_count + p.queued_count for p in top)


def drain_top_level(deadline_s=None, stall_guard_s=None, force_event=None,
                    poll: float = 0.1, progress=None) -> dict:
    """Phase 2. Wait for running files. Ends clean when none are left, or
    early with result 'deadline', 'stall' (no bytes moved for stall_guard_s)
    or 'forced' (force_event set). deadline_s None waits as long as it
    takes (the stall guard still applies). progress(files_left, elapsed_s)
    is called every poll, for a GUI."""
    t0 = time.monotonic()
    transfer_control.note_progress()
    while True:
        busy = _top_busy()
        elapsed = time.monotonic() - t0
        if busy == 0:
            result = "clean"
        elif force_event is not None and force_event.is_set():
            result = "forced"
        elif deadline_s is not None and elapsed >= deadline_s:
            result = "deadline"
        elif stall_guard_s and transfer_control.seconds_since_progress() >= stall_guard_s:
            result = "stall"
        else:
            if progress is not None:
                try:
                    progress(busy, elapsed)
                except Exception:
                    pass
            time.sleep(poll)
            continue
        report = {"result": result, "files_left": busy, "elapsed_s": round(elapsed, 3)}
        (log.info if result == "clean" else log.warning)(f"[Lifecycle] drain: {report}")
        return report


def hard_stage(grace_s: float = 5.0) -> dict:
    """Phase 3. Raise the ABORT flag: queued chunks return a failure at once
    and still report to their file task, which then stops. A network call
    already in flight finishes on its own. Waits up to grace_s for the file
    tasks to end and reports what is left."""
    t0 = time.monotonic()
    transfer_control.ABORT.set()
    end = t0 + grace_s
    while _top_busy() and time.monotonic() < end:
        time.sleep(0.05)
    top, _ = _pools()
    stragglers = {p.name: p.active_count for p in top if p.active_count}
    report = {"stragglers": stragglers, "elapsed_s": round(time.monotonic() - t0, 3)}
    if stragglers:
        log.warning(f"[Lifecycle] hard stage: still running after {grace_s}s (threads cannot be "
                    f"killed; they end when their current call returns): {stragglers}")
    else:
        log.info(f"[Lifecycle] hard stage: all file tasks ended in {report['elapsed_s']}s")
    return report


def close_all_pools(grace_s: float = 2.0) -> list:
    """Phase 4. Chunk pools first, then the top-level pools: close, retire
    the workers, report. Anything still queued here is dropped and logged
    by the pool's own shutdown line."""
    top, chunk = _pools()
    return ([p.shutdown(deadline_s=grace_s, drop_queued=True, grace_s=grace_s) for p in chunk]
            + [p.shutdown(deadline_s=0, drop_queued=True, grace_s=grace_s) for p in top])
