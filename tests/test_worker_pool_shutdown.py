"""
tests/test_worker_pool_shutdown.py
──────────────────────────────────
Task 6A: ElasticWorkerPool.close / shutdown / reopen / wait_idle, and the
parent-task-waits-for-chunk-tasks pattern the upload and download paths use.

Each test uses its own pool and its own ThreadRegistry, so nothing is shared.
Run with pytest, or one file on its own:  python tests/test_worker_pool_shutdown.py
"""
import os
import queue
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sync_engine.worker_pool import ElasticWorkerPool          # noqa: E402
from sync_engine.thread_registry import ThreadRegistry          # noqa: E402


def _pool(n=3, name="t_pool"):
    reg = ThreadRegistry()
    return ElasticWorkerPool(name, n, registry=reg), reg


def _wait(cond, timeout=5.0, step=0.01):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(step)
    return cond()


def test_running_tasks_finish_within_deadline_and_workers_leave():
    pool, reg = _pool(3)
    done = []
    for i in range(3):
        pool.submit(lambda i=i: (time.sleep(0.2), done.append(i)))
    assert _wait(lambda: pool.active_count == 3)
    rep = pool.shutdown(deadline_s=5)
    assert rep["finished"] is True and rep["still_running"] == 0
    assert sorted(done) == [0, 1, 2]
    assert rep["workers_left"] == 0
    assert reg.count_active() == 0, "workers must unregister from the registry"
    assert pool.closed


def test_task_longer_than_deadline_is_reported_and_shutdown_does_not_hang():
    pool, reg = _pool(2)
    release = threading.Event()
    pool.submit(release.wait)
    assert _wait(lambda: pool.active_count == 1)
    t0 = time.monotonic()
    rep = pool.shutdown(deadline_s=0.3, grace_s=0.3)
    took = time.monotonic() - t0
    assert took < 2.0, f"shutdown took {took:.2f}s, must not wait for the stuck task"
    assert rep["finished"] is False
    assert rep["still_running"] == 1
    # the straggler keeps only its own worker; the idle one is gone
    assert rep["workers_left"] == 1
    release.set()
    assert _wait(lambda: reg.count_active() == 0), "straggler must leave after its task ends"


def test_queued_tasks_are_dropped_returned_and_counted():
    pool, _ = _pool(1)
    release = threading.Event()
    ran = []
    pool.submit(release.wait)
    assert _wait(lambda: pool.active_count == 1)
    for i in range(4):
        pool.submit(lambda i=i: ran.append(i))
    assert pool.queued_count == 4
    rep = pool.shutdown(deadline_s=0.2, grace_s=0.2)
    assert rep["dropped"] == 4 and len(rep["dropped_tasks"]) == 4
    assert pool.queued_count == 0
    release.set()
    time.sleep(0.2)
    assert ran == [], "dropped tasks must never run"
    # the returned tuples are (fn, args, kwargs) and can be re-submitted later
    fn, args, kwargs = rep["dropped_tasks"][0]
    fn(*args, **kwargs)
    assert ran == [0]


def test_close_without_drop_still_runs_queued_tasks():
    pool, _ = _pool(1)
    ran = []
    pool.submit(time.sleep, 0.2)
    for i in range(3):
        pool.submit(lambda i=i: ran.append(i))
    assert pool.close(drop_queued=False) == []
    assert pool.wait_idle(5)
    assert sorted(ran) == [0, 1, 2]


def test_submit_after_close_returns_false_and_is_counted():
    pool, _ = _pool(2)
    assert pool.submit(lambda: None) is True
    pool.close()
    ran = []
    assert pool.submit(lambda: ran.append(1)) is False
    assert pool.submit(lambda: ran.append(2)) is False
    assert pool.refused_count == 2
    time.sleep(0.15)
    assert ran == []


def test_reopen_restores_workers_and_accepts_work_with_the_same_limit():
    pool, reg = _pool(3)
    pool.shutdown(deadline_s=1)
    assert reg.count_active() == 0 and pool.worker_count == 0
    pool.reopen()
    assert not pool.closed
    assert pool.current_limit == 3
    assert _wait(lambda: reg.count_active() == 3 and pool.worker_count == 3)
    out = []
    for i in range(6):
        assert pool.submit(lambda i=i: out.append(i)) is True
    assert pool.wait_idle(5) and sorted(out) == list(range(6))


def test_reopen_on_a_pool_that_was_never_closed_changes_nothing():
    pool, reg = _pool(2)
    pool.reopen()
    assert reg.count_active() == 2 and pool.worker_count == 2
    assert pool.submit(lambda: None) is True


def test_reopen_while_a_straggler_is_still_running_keeps_it_as_a_normal_worker():
    pool, reg = _pool(2)
    release = threading.Event()
    pool.submit(release.wait)
    assert _wait(lambda: pool.active_count == 1)
    pool.shutdown(deadline_s=0.1, grace_s=0.1)
    pool.reopen()
    release.set()
    assert _wait(lambda: pool.worker_count == 2 and reg.count_active() == 2)
    out = []
    pool.submit(lambda: out.append(1))
    assert pool.wait_idle(3) and out == [1]


def test_resize_does_not_spawn_workers_in_a_retired_pool():
    pool, reg = _pool(2)
    pool.shutdown(deadline_s=1)
    pool.resize(5)
    time.sleep(0.15)
    assert reg.count_active() == 0 and pool.worker_count == 0
    pool.reopen()
    assert _wait(lambda: pool.worker_count == 5)


def test_shutdown_twice_is_safe():
    pool, _ = _pool(2)
    r1 = pool.shutdown(deadline_s=1)
    r2 = pool.shutdown(deadline_s=1)
    assert r1["finished"] and r2["finished"] and r2["workers_left"] == 0


def test_wait_idle_sees_a_task_that_was_just_taken_from_the_queue():
    """Regression for the count-at-pop rule: the active count rises inside
    the same lock hold as the pop, so there is no instant at which a task is
    in a worker's hand but neither queued nor counted."""
    for _ in range(200):
        pool, _r = _pool(1)
        started = threading.Event()
        pool.submit(lambda: (started.set(), time.sleep(0.02)))
        assert pool.wait_idle(5) is True
        assert started.is_set(), "wait_idle returned before the task even started"
        pool.shutdown(deadline_s=1, grace_s=0.1)


# ── parent task waits for chunk tasks (the upload and download shape) ───────

def _run_parents(top, chunk, n_parents, n_chunks, chunk_secs, results, abort=None):
    """Each parent submits n_chunks chunk tasks and blocks until every one has
    reported, exactly like _upload_file_chunks and the download batch."""
    def parent(pid):
        done = queue.Queue()

        def child(i):
            if abort is not None and abort.is_set():
                done.put(None)
                return
            time.sleep(chunk_secs)
            done.put(i)

        for i in range(n_chunks):
            chunk.submit(child, i)
        got = [done.get() for _ in range(n_chunks)]
        results[pid] = got

    for p in range(n_parents):
        top.submit(parent, p)


def test_two_phase_close_lets_parents_finish_when_the_chunk_pool_stays_open():
    top, _ = _pool(2, "top")
    chunk, _ = _pool(2, "chunk")
    results = {}
    _run_parents(top, chunk, n_parents=6, n_chunks=4, chunk_secs=0.05, results=results)
    assert _wait(lambda: top.active_count == 2)
    dropped = top.close(drop_queued=True)           # phase 1: no new files
    assert len(dropped) == 4, "the four files that had not started are returned"
    assert top.wait_idle(10), "running files must finish while the chunk pool is open"
    assert len(results) == 2 and all(len(v) == 4 for v in results.values())
    chunk.shutdown(deadline_s=2)                    # phase 4: only now
    top.shutdown(deadline_s=2)


def test_dropping_queued_chunks_leaves_parents_waiting_forever():
    """Why the chunk pools must never drop work while a file is running: the
    parent below can never finish. The test releases it afterwards so no
    thread is leaked."""
    top, _ = _pool(1, "top")
    chunk, _ = _pool(1, "chunk")
    results = {}
    _run_parents(top, chunk, n_parents=1, n_chunks=5, chunk_secs=0.2, results=results)
    assert _wait(lambda: chunk.active_count == 1)
    rep = chunk.shutdown(deadline_s=1.0, drop_queued=True, grace_s=0.2)   # the naive approach
    assert rep["dropped"] >= 1
    assert top.wait_idle(1.0) is False, "parent is stuck waiting for chunks that were dropped"
    assert results == {}
    # clean up: run the dropped chunks by hand so the parent can end
    for fn, args, kwargs in rep["dropped_tasks"]:
        fn(*args, **kwargs)
    assert top.wait_idle(5)


def test_abort_flag_makes_queued_chunks_fail_fast_and_parents_still_finish():
    top, _ = _pool(2, "top")
    chunk, _ = _pool(1, "chunk")
    results = {}
    abort = threading.Event()
    _run_parents(top, chunk, n_parents=2, n_chunks=8, chunk_secs=0.3, results=results, abort=abort)
    assert _wait(lambda: chunk.active_count == 1)
    t0 = time.monotonic()
    abort.set()                                      # the hard stage
    assert top.wait_idle(5), "parents must end after the abort flag"
    took = time.monotonic() - t0
    assert took < 1.5, f"took {took:.2f}s; only the one in-flight chunk may still be running"
    assert len(results) == 2
    flat = [x for v in results.values() for x in v]
    assert flat.count(None) >= 12, "queued chunks must have failed fast, not run"
    chunk.shutdown(deadline_s=1)
    top.shutdown(deadline_s=1)


if __name__ == "__main__":
    sys.exit(__import__("pytest").main([__file__, "-q"]))
