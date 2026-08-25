"""
tests/test_state_sync_dispatch_pool.py
─────────────────────────────────────────
Unit tests for Subsection 1J‑1 (MPSAS_Phase1_DevGuide_Section1J_Subsections
.docx; companion MPSAS_Phase1_DevGuide_Section1J_Addendum.docx, §2.1, pool
half): sync_engine.state.SYNC_DISPATCH_POOL / resize_sync_dispatch_pool().

Per 1J‑1's own Acceptance Check:
  - resize up/down mid-flight, confirm no deadlock, no permit leak, never
    resizes to 0 — same shape as Section 1B's own worker_pool tests
    (tests/test_worker_pool.py), applied to this pool instance via the
    state.py wrapper (same convention tests/test_pool_split_section5c_i.py
    already uses for LARGE_PAYLOAD_SEMAPHORE).
  - resize_sync_dispatch_pool() returns the new lane count and is safe to
    call before any file dispatch has ever happened (pool exists at
    import time, unused — nothing calls it until Subsection 1J‑2).
  - This subsection is purely additive: importing sync_engine.state must
    not require sync_ops.py or throttle_monitor.py to be touched, and
    must not raise (in particular, must not trip a load-time import
    cycle through get_gate4_limit() — see state.py's own Section 1J‑1
    block comment for why that risk exists and how it's avoided).

This file does NOT re-run tests/test_pool_split_section5c_i.py,
tests/test_worker_pool.py, or tests/test_thread_registry.py — 1J‑1's
Acceptance Check requires those pass UNMODIFIED, which is a "run them
as-is" check, not something duplicated here. See Subsection 1J‑1's own
Acceptance Check text.

Standalone script (no pytest dependency), same convention as
tests/test_worker_pool.py / tests/test_pool_split_section5c_i.py:
    python tests/test_state_sync_dispatch_pool.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import sync_engine.state as state  # noqa: E402


# ══════════════════════════════════════════════════════════════════════════
# SYNC_DISPATCH_POOL exists at import time, unused, additive-only
# ══════════════════════════════════════════════════════════════════════════

def test_pool_exists_at_import_time():
    # No dispatch site calls this pool yet (that's Subsection 1J‑2) — the
    # pool must nonetheless already be a real, fully-constructed
    # ElasticWorkerPool the instant sync_engine.state is imported, same as
    # TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE.
    assert state.SYNC_DISPATCH_POOL is not None
    assert state.SYNC_DISPATCH_POOL.current_limit >= 1


def test_pool_is_independent_instance_from_the_other_two_pools():
    # A third, separate ElasticWorkerPool — not an alias for either
    # existing pool (same independence Section 1D already established
    # between TRANSFER_SEMAPHORE and LARGE_PAYLOAD_SEMAPHORE).
    assert state.SYNC_DISPATCH_POOL is not state.TRANSFER_SEMAPHORE
    assert state.SYNC_DISPATCH_POOL is not state.LARGE_PAYLOAD_SEMAPHORE


def test_resize_sync_dispatch_pool_safe_before_any_dispatch_ever_happened():
    # Nothing has ever called SYNC_DISPATCH_POOL.submit() at this point in
    # the process (1J‑2 hasn't landed yet) — resize must still work,
    # cleanly, on a pool that has never actually run a task.
    result = state.resize_sync_dispatch_pool(3)
    assert result == 3
    assert state.SYNC_DISPATCH_POOL.current_limit == 3
    assert state._current_sync_dispatch_lanes == 3
    state.resize_sync_dispatch_pool(1)  # restore


def test_resize_sync_dispatch_pool_returns_the_new_lane_count():
    assert state.resize_sync_dispatch_pool(4) == 4
    assert state.resize_sync_dispatch_pool(2) == 2
    state.resize_sync_dispatch_pool(1)  # restore


def test_resize_sync_dispatch_pool_independent_of_the_other_two_pools():
    # Moving SYNC_DISPATCH_POOL must not disturb TRANSFER_SEMAPHORE or
    # LARGE_PAYLOAD_SEMAPHORE, and vice versa — own lock, own pool, same
    # independence resize_large_payload_semaphore() already proves
    # against resize_transfer_semaphore() in test_pool_split_section5c_i.py.
    state.resize_transfer_semaphore(6)
    state.resize_large_payload_semaphore(2)
    state.resize_sync_dispatch_pool(5)
    assert state._current_lanes == 6
    assert state._current_large_lanes == 2
    assert state._current_sync_dispatch_lanes == 5

    state.resize_sync_dispatch_pool(3)
    assert state._current_sync_dispatch_lanes == 3
    assert state._current_lanes == 6, \
        "resizing SYNC_DISPATCH_POOL must not touch TRANSFER_SEMAPHORE"
    assert state._current_large_lanes == 2, \
        "resizing SYNC_DISPATCH_POOL must not touch LARGE_PAYLOAD_SEMAPHORE"

    # Restore all three to sane values for later tests in this file.
    state.resize_transfer_semaphore(4)
    state.resize_large_payload_semaphore(1)
    state.resize_sync_dispatch_pool(1)


# ══════════════════════════════════════════════════════════════════════════
# resize() — never resizes to 0
# ══════════════════════════════════════════════════════════════════════════

def test_resize_sync_dispatch_pool_never_goes_to_zero():
    result = state.resize_sync_dispatch_pool(0)
    assert result == 1, "0 must be clamped up to 1 — never fully starve the pool"
    result = state.resize_sync_dispatch_pool(-5)
    assert result == 1
    state.resize_sync_dispatch_pool(1)  # restore


# ══════════════════════════════════════════════════════════════════════════
# resize() — grow/shrink mid-flight, no deadlock, no permit leak
# (same shape as tests/test_worker_pool.py's own resize tests, driven
# through the state.py wrapper this time)
# ══════════════════════════════════════════════════════════════════════════

def test_resize_up_mid_flight_increases_observed_concurrency():
    state.resize_sync_dispatch_pool(2)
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
            state.SYNC_DISPATCH_POOL.submit(work)
        time.sleep(0.05)
        assert state.resize_sync_dispatch_pool(6) == 6

        assert done.wait(timeout=10), "work did not complete in time after grow"
        assert peak > 2, f"resize(6) mid-flight never increased observed concurrency (peak={peak})"
        assert peak <= 6, f"observed concurrency {peak} exceeded the grown limit 6"
    finally:
        state.resize_sync_dispatch_pool(1)


def test_resize_down_mid_flight_no_deadlock_no_permit_leak():
    state.resize_sync_dispatch_pool(5)
    try:
        assert state.SYNC_DISPATCH_POOL.current_limit == 5
        state.resize_sync_dispatch_pool(2)
        assert state.SYNC_DISPATCH_POOL.current_limit == 2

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
        while state.SYNC_DISPATCH_POOL.active_count > 0 and time.monotonic() < deadline:
            time.sleep(0.01)  # let the shrink's shutdown sentinels drain first

        for _ in range(n):
            state.SYNC_DISPATCH_POOL.submit(work)
        assert done.wait(timeout=10), "resize(2) after a shrink appears to have deadlocked"
        assert peak <= 2, f"post-shrink concurrency {peak} exceeded the new limit 2 (permit leak)"
    finally:
        state.resize_sync_dispatch_pool(1)


def test_resize_grow_then_shrink_then_grow_again_converges_each_time():
    state.resize_sync_dispatch_pool(2)
    try:
        for target in (5, 1, 4, 2):
            assert state.resize_sync_dispatch_pool(target) == target
            assert state.SYNC_DISPATCH_POOL.current_limit == target
        time.sleep(0.2)  # let the last shrink's background absorb settle
    finally:
        state.resize_sync_dispatch_pool(1)


TESTS = [
    test_pool_exists_at_import_time,
    test_pool_is_independent_instance_from_the_other_two_pools,
    test_resize_sync_dispatch_pool_safe_before_any_dispatch_ever_happened,
    test_resize_sync_dispatch_pool_returns_the_new_lane_count,
    test_resize_sync_dispatch_pool_independent_of_the_other_two_pools,
    test_resize_sync_dispatch_pool_never_goes_to_zero,
    test_resize_up_mid_flight_increases_observed_concurrency,
    test_resize_down_mid_flight_no_deadlock_no_permit_leak,
    test_resize_grow_then_shrink_then_grow_again_converges_each_time,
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
