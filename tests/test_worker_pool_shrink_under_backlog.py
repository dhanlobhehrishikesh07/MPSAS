"""
tests/test_worker_pool_shrink_under_backlog.py
───────────────────────────────────────────────
Stage 6, NEXT_STEPS task 3.  Plan: ACTIVE_DOCS/TIER_A_session_notes/
SESSION_2026-10-13_1426_STAGE6_T3.md (approved by owner 2026-10-13).

What this proves
────────────────
ElasticWorkerPool.resize(smaller) must reduce REAL concurrency soon after
the call, even while a large backlog of work is still queued.  The old
implementation queued "shutdown" sentinels on the SAME queue as the real
work, so every worker kept taking real tasks until the whole backlog was
done and the pool stayed at its old size.  This test FAILS on that code
(peak concurrency 8 after resize(2)) and must PASS once task 4 is done.

Method (owner's "several independent counters" idea)
────────────────────────────────────────────────────
  ASSERTED : serving_now — counted by the TASKS THEMSELVES (+1 on start,
             -1 on end).  It does not read the pool's own bookkeeping, so
             it cannot be wrong in the same way as the bug.
  PRINTED  : queue length, tasks completed, live workers (registry),
             pool.current_limit, pool.active_count.  Diagnosis only —
             never asserted, so the test cannot inherit a pool bookkeeping
             bug.

Scope: one bare ElasticWorkerPool (no sync_ops/apply_ops/state).  The five
named pools are task 5.  No grow check here (task 5).  No source change.

Standalone script, same convention as tests/test_worker_pool.py (also
collectable by pytest):
    python tests/test_worker_pool_shrink_under_backlog.py
Exits non-zero if the assertion fails.
"""
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.thread_registry import ThreadRegistry  # noqa: E402
from sync_engine.worker_pool import ElasticWorkerPool    # noqa: E402

START_WORKERS = 8
SHRINK_TO = 2
N_TASKS = 200
TASK_SECONDS = 0.15
RESIZE_AFTER = 0.5       # seconds of full-speed running before resize
GRACE = 0.3              # tasks already running may finish (2 task lengths)
OBSERVE_AFTER_GRACE = 1.5
SAMPLE_EVERY = 0.05


def test_shrink_under_backlog_reduces_real_concurrency():
    reg = ThreadRegistry()
    pool = ElasticWorkerPool("SHRINK_BACKLOG_TEST", START_WORKERS, registry=reg)

    lock = threading.Lock()
    serving = {"now": 0, "completed": 0}
    starts = []              # (seconds since t0, serving_now just after start)
    stop = threading.Event()
    t0 = time.monotonic()

    def task():
        if stop.is_set():    # cleanup: remaining backlog drains instantly
            return
        with lock:
            serving["now"] += 1
            starts.append((time.monotonic() - t0, serving["now"]))
        try:
            time.sleep(TASK_SECONDS)
        finally:
            with lock:
                serving["now"] -= 1
                serving["completed"] += 1

    samples = []             # printed only

    def sample():
        q = getattr(pool, "_tasks", None)
        with lock:
            now, done = serving["now"], serving["completed"]
        samples.append({
            "t": round(time.monotonic() - t0, 2),
            "serving_now": now,
            "completed": done,
            "queue_len": len(q) if q is not None else "n/a",
            "live_workers": reg.count_active(),
            "pool_limit": pool.current_limit,
            "pool_active": pool.active_count,
        })

    try:
        for _ in range(N_TASKS):
            pool.submit(task)

        while time.monotonic() - t0 < RESIZE_AFTER:
            sample()
            time.sleep(SAMPLE_EVERY)

        t_resize = time.monotonic() - t0
        pool.resize(SHRINK_TO)

        t_end = t_resize + GRACE + OBSERVE_AFTER_GRACE
        while time.monotonic() - t0 < t_end:
            sample()
            time.sleep(SAMPLE_EVERY)

        with lock:
            still_backlog = serving["completed"] < N_TASKS - 20
        assert still_backlog, (
            "test setup broken: backlog finished before the observation "
            "window ended, so the shrink was not tested under load")

        # ASSERTED: every task start after the grace window.
        late = [(t, n) for (t, n) in starts if t >= t_resize + GRACE]
        assert late, "test setup broken: no tasks started after grace window"
        peak_t, peak = max(late, key=lambda x: x[1])
        if peak > SHRINK_TO:
            series = "; ".join(
                f"t={s['t']} serving={s['serving_now']} live={s['live_workers']} "
                f"limit={s['pool_limit']} queue={s['queue_len']} "
                f"done={s['completed']}" for s in samples)
            raise AssertionError(
                f"peak concurrency {peak} after resize({SHRINK_TO}); "
                f"allowed {SHRINK_TO} (resize at t={t_resize:.2f}s, grace "
                f"{GRACE}s, first breach window peak seen at t={peak_t:.2f}s; "
                f"pool_limit reports {pool.current_limit}, registry live "
                f"workers {reg.count_active()}). Samples: {series}")
    finally:
        stop.set()           # remaining queued tasks now return immediately
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            with lock:
                if serving["now"] == 0:
                    break
            time.sleep(0.05)
        time.sleep(0.2)      # let the drained backlog finish


TESTS = [test_shrink_under_backlog_reduces_real_concurrency]


def main():
    failures = 0
    for t in TESTS:
        try:
            t()
            print(f"PASS  {t.__name__}")
        except AssertionError as e:
            failures += 1
            print(f"FAIL  {t.__name__}: {e}")
        except Exception as e:
            failures += 1
            print(f"ERROR {t.__name__}: {type(e).__name__}: {e}")
    print(f"\n{len(TESTS) - failures}/{len(TESTS)} passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
