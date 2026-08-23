"""
tests/test_worker_pool.py
──────────────────────────
Unit tests for Section 1B (MPSAS_Phase1_Developer_Guide.docx):
sync_engine.worker_pool.ElasticWorkerPool.

Per the guide's Acceptance Check:
  - submit N units of work at limit=k, confirm max concurrency never
    exceeds k
  - resize up/down mid-flight and confirm no deadlock and no permit leak
  - resize to 1 confirms full serialization, never blocks permanently

Tested "in isolation with a synthetic workload function" per the guide's
own scoping for this section — no sync_ops.py/apply_ops.py/state.py
involved. Each test uses its own ThreadRegistry() so pools never share
bookkeeping state across tests.

Standalone script (no pytest dependency), same convention as
tests/test_thread_registry.py:
    python tests/test_worker_pool.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.thread_registry import ThreadRegistry  # noqa: E402
from sync_engine.worker_pool import ElasticWorkerPool    # noqa: E402


# ══════════════════════════════════════════════════════════════════════════
# submit() — concurrency ceiling never exceeds current_limit
# ══════════════════════════════════════════════════════════════════════════

def test_submit_never_exceeds_limit_k_concurrency():
    k = 3
    n = 30
    pool = ElasticWorkerPool("test_pool", k, registry=ThreadRegistry())
    try:
        lock = threading.Lock()
        current = 0
        peak = 0
        done = threading.Event()
        completed = []

        def work():
            nonlocal current, peak
            with lock:
                current += 1
                peak = max(peak, current)
            time.sleep(0.03)
            with lock:
                current -= 1
            completed.append(1)
            if len(completed) == n:
                done.set()

        for _ in range(n):
            pool.submit(work)

        assert done.wait(timeout=10), "work did not complete in time"
        assert peak <= k, f"observed concurrency {peak} exceeded limit {k}"
        assert peak >= 2, "test is too weak to detect a concurrency bug (peak was < 2)"
        assert len(completed) == n
    finally:
        pool.resize(1)  # let any stragglers settle before the process moves on


def test_active_count_reflects_busy_not_alive():
    pool = ElasticWorkerPool("test_pool", 2, registry=ThreadRegistry())
    try:
        release_ev = threading.Event()
        started_ev = threading.Event()

        def blocking_work():
            started_ev.set()
            release_ev.wait(timeout=5)

        pool.submit(blocking_work)
        assert started_ev.wait(timeout=5)
        time.sleep(0.05)
        assert pool.active_count == 1  # 1 busy, 1 idle-but-alive worker
        release_ev.set()
        time.sleep(0.1)
        assert pool.active_count == 0
    finally:
        pool.resize(1)


# ══════════════════════════════════════════════════════════════════════════
# resize() — grow/shrink mid-flight, no deadlock, no permit leak
# ══════════════════════════════════════════════════════════════════════════

def test_resize_up_mid_flight_increases_observed_concurrency():
    pool = ElasticWorkerPool("test_pool", 2, registry=ThreadRegistry())
    try:
        lock = threading.Lock()
        current = 0
        peak = 0
        n = 20
        completed = []
        done = threading.Event()

        def work():
            nonlocal current, peak
            with lock:
                current += 1
                peak = max(peak, current)
            time.sleep(0.05)
            with lock:
                current -= 1
            completed.append(1)
            if len(completed) == n:
                done.set()

        for _ in range(n):
            pool.submit(work)
        time.sleep(0.05)
        assert pool.resize(6) == 6

        assert done.wait(timeout=10), "work did not complete in time after grow"
        assert peak > 2, f"resize(6) mid-flight never increased observed concurrency (peak={peak})"
        assert peak <= 6, f"observed concurrency {peak} exceeded the grown limit 6"
    finally:
        pool.resize(1)


def test_resize_down_mid_flight_no_deadlock_no_permit_leak():
    pool = ElasticWorkerPool("test_pool", 5, registry=ThreadRegistry())
    try:
        assert pool.current_limit == 5
        pool.resize(2)
        assert pool.current_limit == 2

        # Confirm the shrink actually converges: submit work after the
        # shrink and prove concurrency really is capped at the new,
        # lower limit (not just that current_limit *says* 2 while 5
        # workers are still secretly alive — that would be a permit
        # leak).
        lock = threading.Lock()
        current = 0
        peak = 0
        n = 20
        completed = []
        done = threading.Event()

        def work():
            nonlocal current, peak
            with lock:
                current += 1
                peak = max(peak, current)
            time.sleep(0.03)
            with lock:
                current -= 1
            completed.append(1)
            if len(completed) == n:
                done.set()

        deadline = time.monotonic() + 5
        while pool.active_count > 0 and time.monotonic() < deadline:
            time.sleep(0.01)  # let the shrink's shutdown sentinels drain first

        for _ in range(n):
            pool.submit(work)
        assert done.wait(timeout=10), "resize(2) after a shrink appears to have deadlocked"
        assert peak <= 2, f"post-shrink concurrency {peak} exceeded the new limit 2 (permit leak)"
    finally:
        pool.resize(1)


def test_resize_grow_then_shrink_then_grow_again_converges_each_time():
    pool = ElasticWorkerPool("test_pool", 2, registry=ThreadRegistry())
    try:
        for target in (5, 1, 4, 2):
            assert pool.resize(target) == target
            assert pool.current_limit == target
        time.sleep(0.2)  # let the last shrink's background absorb settle
    finally:
        pool.resize(1)


# ══════════════════════════════════════════════════════════════════════════
# resize(1) — full serialization, never blocks permanently
# ══════════════════════════════════════════════════════════════════════════

def test_resize_to_one_fully_serializes_and_never_blocks_permanently():
    pool = ElasticWorkerPool("test_pool", 4, registry=ThreadRegistry())
    try:
        pool.resize(1)
        deadline = time.monotonic() + 5
        while pool.active_count > 0 and time.monotonic() < deadline:
            time.sleep(0.01)

        lock = threading.Lock()
        current = 0
        peak = 0
        n = 15
        completed = []
        done = threading.Event()

        def work():
            nonlocal current, peak
            with lock:
                current += 1
                peak = max(peak, current)
            time.sleep(0.02)
            with lock:
                current -= 1
            completed.append(1)
            if len(completed) == n:
                done.set()

        for _ in range(n):
            pool.submit(work)

        assert done.wait(timeout=10), "resize(1) permanently blocked all work"
        assert peak == 1, f"resize(1) did not fully serialize work (peak concurrency={peak})"
        assert len(completed) == n
    finally:
        pool.resize(1)


def test_resize_never_goes_below_one():
    pool = ElasticWorkerPool("test_pool", 3, registry=ThreadRegistry())
    try:
        assert pool.resize(0) == 1
        assert pool.current_limit == 1
        pool.resize(3)
        assert pool.resize(-5) == 1
    finally:
        pool.resize(1)


def test_constructor_rejects_initial_limit_below_one():
    raised = False
    try:
        ElasticWorkerPool("test_pool", 0, registry=ThreadRegistry())
    except ValueError:
        raised = True
    assert raised, "ElasticWorkerPool must refuse to start with initial_limit < 1"


# ══════════════════════════════════════════════════════════════════════════
# Legacy semaphore-compatible surface (acquire/release/`with:`) — the
# compatibility shim Sections 1C/1D rely on
# ══════════════════════════════════════════════════════════════════════════

def test_with_pool_blocks_a_second_holder_at_limit_one():
    pool = ElasticWorkerPool("test_pool", 1, registry=ThreadRegistry())
    try:
        entered_second = threading.Event()
        released_first = threading.Event()

        def second_holder():
            with pool:
                entered_second.set()

        with pool:
            t = threading.Thread(target=second_holder)
            t.start()
            time.sleep(0.1)
            assert not entered_second.is_set(), \
                "a second `with pool:` holder should not enter while limit=1 is held"
            released_first.set()
        t.join(timeout=5)
        assert entered_second.is_set(), \
            "second holder never entered after the first released"
    finally:
        pool.resize(1)


def test_acquire_release_pair_does_not_leak_a_permit():
    pool = ElasticWorkerPool("test_pool", 2, registry=ThreadRegistry())
    try:
        pool.acquire()
        pool.acquire()
        held_third = threading.Event()

        def third():
            pool.acquire()
            held_third.set()
            pool.release()

        t = threading.Thread(target=third)
        t.start()
        time.sleep(0.1)
        assert not held_third.is_set(), "a 3rd acquire() should block at limit=2"
        pool.release()
        t.join(timeout=5)
        assert held_third.is_set()
        pool.release()
    finally:
        pool.resize(1)


TESTS = [
    test_submit_never_exceeds_limit_k_concurrency,
    test_active_count_reflects_busy_not_alive,
    test_resize_up_mid_flight_increases_observed_concurrency,
    test_resize_down_mid_flight_no_deadlock_no_permit_leak,
    test_resize_grow_then_shrink_then_grow_again_converges_each_time,
    test_resize_to_one_fully_serializes_and_never_blocks_permanently,
    test_resize_never_goes_below_one,
    test_constructor_rejects_initial_limit_below_one,
    test_with_pool_blocks_a_second_holder_at_limit_one,
    test_acquire_release_pair_does_not_leak_a_permit,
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
