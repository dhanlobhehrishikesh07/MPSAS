"""
tests/test_worker_pool_badges.py
─────────────────────────────────
Stage 6, NEXT_STEPS task 4.  Plan: ACTIVE_DOCS/TIER_A_session_notes/
SESSION_2026-10-14_1357_STAGE6_T4.md (approved by owner).

Covers the badge rule of ElasticWorkerPool (sync_engine/worker_pool.py):
every worker holds a badge 1..current_limit; a worker whose badge is
above the limit never takes another task and leaves; growing starts a
worker only for badges that have none.  The headline defect (shrink under
a backlog) is proven by tests/test_worker_pool_shrink_under_backlog.py;
this file covers the cases around it.

  1. idle shrink 8 -> 2 settles at exactly 2 workers, badges {1, 2}
  2. shrink then grow before surplus workers leave: no extra workers
  3. random resize stress: settles at exactly the final limit
  4. leave-while-grow race: pool always converges to current_limit
  5. legacy gate permits (_value) still converge to current_limit
  6. a task already running is never cut off by a shrink

Reads pool._badges (a private table) on purpose: the badge set is the
thing under test.  Everything else uses the public API and the registry.

Standalone script, same convention as tests/test_worker_pool.py (also
collectable by pytest):   python tests/test_worker_pool_badges.py
"""
import random
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.thread_registry import ThreadRegistry  # noqa: E402
from sync_engine.worker_pool import ElasticWorkerPool    # noqa: E402


def _wait_until(cond, timeout=5.0, step=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return True
        time.sleep(step)
    return cond()


def _badges(pool):
    with pool._resize_lock:
        return set(pool._badges)


def _make(limit):
    reg = ThreadRegistry()
    return ElasticWorkerPool("badge_test", limit, registry=reg), reg


# ── 1 ───────────────────────────────────────────────────────────────────

def test_idle_shrink_settles_at_exactly_the_target_with_lowest_badges():
    pool, reg = _make(8)
    try:
        assert _badges(pool) == set(range(1, 9))
        pool.resize(2)
        assert _wait_until(lambda: reg.count_active() == 2), (
            f"idle shrink did not settle: {reg.count_active()} workers alive")
        assert _badges(pool) == {1, 2}, f"badges left: {_badges(pool)}"
        # And it stays there (no worker below the target leaves).
        time.sleep(0.3)
        assert reg.count_active() == 2 and _badges(pool) == {1, 2}
    finally:
        pool.resize(1)


# ── 2 ───────────────────────────────────────────────────────────────────

def test_shrink_then_grow_before_surplus_leave_hires_nobody_extra():
    pool, reg = _make(6)
    release = threading.Event()
    peak_alive = [0]
    try:
        def hold():
            release.wait(timeout=5)

        for _ in range(6):
            pool.submit(hold)
        assert _wait_until(lambda: pool.active_count == 6)
        pool.resize(2)          # badges 3..6 are surplus but still busy
        pool.resize(6)          # all six badges legal again
        peak_alive[0] = max(peak_alive[0], reg.count_active())
        release.set()
        time.sleep(0.4)
        assert reg.count_active() == 6, (
            f"expected 6 workers, registry has {reg.count_active()}")
        assert _badges(pool) == set(range(1, 7)), _badges(pool)
        assert peak_alive[0] == 6, f"extra workers were hired: {peak_alive[0]}"
    finally:
        release.set()
        pool.resize(1)


# ── 3 ───────────────────────────────────────────────────────────────────

def test_random_resize_stress_settles_at_the_final_limit_without_leaks():
    pool, reg = _make(4)
    rng = random.Random(4242)
    done = {"n": 0}
    lock = threading.Lock()
    total = 300

    def work():
        time.sleep(0.005)
        with lock:
            done["n"] += 1

    try:
        for _ in range(total):
            pool.submit(work)
        for _ in range(60):
            pool.resize(rng.randint(1, 10))
            time.sleep(0.003)
        pool.resize(4)
        assert _wait_until(lambda: done["n"] == total, timeout=15), (
            f"only {done['n']}/{total} tasks completed (lost work)")
        assert _wait_until(lambda: reg.count_active() == 4), (
            f"expected 4 workers, registry has {reg.count_active()}")
        assert _badges(pool) == {1, 2, 3, 4}, _badges(pool)
    finally:
        pool.resize(1)


# ── 4 ───────────────────────────────────────────────────────────────────

def test_leave_while_grow_race_always_converges_to_current_limit():
    pool, reg = _make(4)
    try:
        for i in range(150):
            a = threading.Thread(target=pool.resize, args=(1,))
            b = threading.Thread(target=pool.resize, args=(4,))
            first, second = (a, b) if i % 2 else (b, a)
            first.start()
            second.start()
            first.join()
            second.join()
            limit = pool.current_limit
            want = set(range(1, limit + 1))
            ok = _wait_until(lambda: (_badges(pool) == want
                                      and reg.count_active() == limit),
                             timeout=3)
            assert ok, (f"round {i}: limit {limit}, badges {_badges(pool)}, "
                        f"alive {reg.count_active()}")
    finally:
        pool.resize(1)


# ── 5 ───────────────────────────────────────────────────────────────────

def test_legacy_gate_permits_still_follow_the_limit():
    pool, reg = _make(5)
    try:
        pool.resize(1)
        assert _wait_until(lambda: pool._value == 1), f"_value={pool._value}"
        pool.resize(4)
        assert _wait_until(lambda: pool._value == 4), f"_value={pool._value}"
        assert pool.current_limit == 4
    finally:
        pool.resize(1)


# ── 6 ───────────────────────────────────────────────────────────────────

def test_running_task_is_never_cut_off_by_a_shrink():
    pool, reg = _make(4)
    finished = []
    lock = threading.Lock()
    try:
        def slow():
            time.sleep(0.4)
            with lock:
                finished.append(1)

        for _ in range(4):
            pool.submit(slow)
        assert _wait_until(lambda: pool.active_count == 4)
        pool.resize(1)
        assert _wait_until(lambda: len(finished) == 4, timeout=5), (
            f"a running task was cut off: {len(finished)}/4 finished")
        assert _wait_until(lambda: reg.count_active() == 1)
        assert _badges(pool) == {1}
    finally:
        pool.resize(1)


TESTS = [
    test_idle_shrink_settles_at_exactly_the_target_with_lowest_badges,
    test_shrink_then_grow_before_surplus_leave_hires_nobody_extra,
    test_random_resize_stress_settles_at_the_final_limit_without_leaks,
    test_leave_while_grow_race_always_converges_to_current_limit,
    test_legacy_gate_permits_still_follow_the_limit,
    test_running_task_is_never_cut_off_by_a_shrink,
]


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
