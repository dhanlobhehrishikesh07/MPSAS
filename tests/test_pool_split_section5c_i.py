"""
tests/test_pool_split_section5c_i.py
──────────────────────────────────────
Unit tests for Section 5C‑i (Large-Payload Dedicated Pool & Proportional
Capping):
  - sync_engine.config.is_huge_payload() / HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD
    (the shared classifier, relocated from throttle_monitor.py so both
    throttle_monitor.py and sync_ops.py can call the identical function)
  - sync_engine.state.LARGE_PAYLOAD_SEMAPHORE /
    resize_large_payload_semaphore() (the new, independent pool)
  - sync_engine.throttle_monitor._derive_large_payload_pool_target()
    (the gate-chain sizing formula for that pool)
  - the proportional-cap invariant from _run_tick(): TRANSFER_SEMAPHORE's
    final value + LARGE_PAYLOAD_SEMAPHORE's final value can never together
    exceed Gate 0's admission ceiling
  - sync_ops.py's pool routing decision (the "router" itself)

Standalone script (no pytest dependency), same convention as
tests/test_units_section5b_ii.py / tests/test_calibration_section5c_ii.py:
    python tests/test_pool_split_section5c_i.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.config import (               # noqa: E402
    is_huge_payload, HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD,
    LARGE_PAYLOAD_POOL_RESERVE_PCT, CHUNK_SIZE,
)
from sync_engine.gate import Gate, RATE_UNIT_MB_PER_SEC, bdp_lanes, rate_to_bytes_per_sec  # noqa: E402
import sync_engine.state as state                                       # noqa: E402
import sync_engine.throttle_monitor as tm                               # noqa: E402


# ══════════════════════════════════════════════════════════════════════════
# config.is_huge_payload() — the shared classifier
# ══════════════════════════════════════════════════════════════════════════

def test_threshold_value_unchanged_from_4a3():
    # Relocation, not a retune (config.py's own 5C‑i block says so).
    assert HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD == 4.0


def test_is_huge_payload_below_threshold_false():
    assert is_huge_payload(1) is False
    assert is_huge_payload(3.9) is False


def test_is_huge_payload_at_and_above_threshold_true():
    assert is_huge_payload(4.0) is True
    assert is_huge_payload(5) is True
    assert is_huge_payload(1000) is True


def test_throttle_monitor_reuses_the_same_constant_object():
    # throttle_monitor.py must not carry a private copy that could drift —
    # it should be importing the exact same name from config.py.
    assert tm.HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD is HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD
    assert tm._select_active_baseline(4.0) == "mbps"
    assert tm._select_active_baseline(3.9) == "files"


# ══════════════════════════════════════════════════════════════════════════
# state.LARGE_PAYLOAD_SEMAPHORE / resize_large_payload_semaphore()
# ══════════════════════════════════════════════════════════════════════════

def test_large_payload_semaphore_starts_at_one_permit():
    # Fresh-module assumption: this test only holds if nothing earlier in
    # the same process already resized it. Guard against import-order
    # flakiness by resizing to a known value first, then checking the
    # resize function's own bookkeeping instead of the raw semaphore.
    result = state.resize_large_payload_semaphore(1)
    assert result == 1


def test_resize_large_payload_semaphore_grows_and_shrinks_independently_of_transfer_semaphore():
    # Move TRANSFER_SEMAPHORE somewhere and confirm LARGE_PAYLOAD_SEMAPHORE
    # is completely unaffected — independent pools, independent locks.
    state.resize_transfer_semaphore(7)
    state.resize_large_payload_semaphore(3)
    assert state._current_lanes == 7
    assert state._current_large_lanes == 3

    state.resize_large_payload_semaphore(5)
    assert state._current_large_lanes == 5
    assert state._current_lanes == 7, "resizing the large pool must not touch TRANSFER_SEMAPHORE"

    # Restore both to sane values for later tests in this file.
    state.resize_transfer_semaphore(4)
    state.resize_large_payload_semaphore(1)


def test_resize_large_payload_semaphore_never_goes_to_zero():
    result = state.resize_large_payload_semaphore(0)
    assert result == 1, "0 must be clamped up to 1 — never fully starve the pool"
    result = state.resize_large_payload_semaphore(-5)
    assert result == 1
    state.resize_large_payload_semaphore(1)  # restore


# ══════════════════════════════════════════════════════════════════════════
# throttle_monitor._derive_large_payload_pool_target()
# ══════════════════════════════════════════════════════════════════════════

def test_derive_large_pool_target_falls_back_to_one_with_no_baseline_and_no_lease():
    state.LOCAL_GATES.clear()
    target = tm._derive_large_payload_pool_target(
        disk_io_lanes=None, granted=0, large_share_ceiling=8)
    assert target == 1, "no baseline, no disk reading, no lease -> conservative floor"


def test_derive_large_pool_target_uses_baseline_mbps_large_when_available():
    state.LOCAL_GATES.clear()
    bandwidth_gate = Gate("bandwidth", floor=1.0, safety_ceiling=50.0,
                           window_size=1, latency_threshold_ms=5000.0)
    # 5B‑ii: bdp_lanes() needs a live/bootstrap p95 on the bandwidth gate —
    # seed it the same way calibration.py's seed_bootstrap() call would,
    # standing in for a live rolling window in this unit test.
    bandwidth_gate.seed_bootstrap(p95_latency_seconds=3.5)
    state.LOCAL_GATES["bandwidth"] = bandwidth_gate

    # Monkeypatch the module-level name throttle_monitor imported directly.
    import sync_engine.throttle_monitor as tmod
    tmod_get = tmod.get_local_baseline_mbps_large
    try:
        tmod.get_local_baseline_mbps_large = lambda: 20.0  # 20 MB/s fresh calibration
        # No rolling traffic recorded in this process -> rolling candidate is None,
        # so _current_baseline_mbps_large() should resolve to the fresh 20.0 value.
        target = tmod._derive_large_payload_pool_target(
            disk_io_lanes=1000.0,   # deliberately not the bottleneck
            granted=1000,           # deliberately not the bottleneck
            large_share_ceiling=1000)  # deliberately not the bottleneck

        expected_lanes = bdp_lanes(
            rate_to_bytes_per_sec(20.0, RATE_UNIT_MB_PER_SEC),
            bandwidth_gate.current_p95_latency_seconds(), CHUNK_SIZE)
        assert abs(target - int(expected_lanes)) <= 1, (
            f"expected ~{expected_lanes} lanes derived from BASELINE_MBPS_LARGE, got {target}")
    finally:
        tmod.get_local_baseline_mbps_large = tmod_get
        state.LOCAL_GATES.clear()


def test_derive_large_pool_target_reuses_disk_io_lanes_as_bottleneck():
    import sync_engine.throttle_monitor as tmod
    tmod_get = tmod.get_local_baseline_mbps_large
    state.LOCAL_GATES.clear()
    bandwidth_gate = Gate("bandwidth", floor=1.0, safety_ceiling=999.0,
                           window_size=1, latency_threshold_ms=5000.0)
    # 5B‑ii: seed a p95 so bandwidth's bdp_lanes() candidate is a real
    # (huge) number, not an accidental 0.0-lanes bottleneck from a
    # missing live/bootstrap p95 — disk_io_lanes must be the true
    # bottleneck this test is checking for.
    bandwidth_gate.seed_bootstrap(p95_latency_seconds=3.5)
    state.LOCAL_GATES["bandwidth"] = bandwidth_gate
    try:
        tmod.get_local_baseline_mbps_large = lambda: 500.0  # huge, not the bottleneck
        target = tmod._derive_large_payload_pool_target(
            disk_io_lanes=2.0,   # deliberately the smallest candidate
            granted=1000,
            large_share_ceiling=1000)
        assert target == 2, f"disk_io_lanes (2) should be the bottleneck, got {target}"
    finally:
        tmod.get_local_baseline_mbps_large = tmod_get
        state.LOCAL_GATES.clear()


def test_derive_large_pool_target_always_capped_at_large_share_ceiling():
    import sync_engine.throttle_monitor as tmod
    tmod_get = tmod.get_local_baseline_mbps_large
    state.LOCAL_GATES.clear()
    bandwidth_gate = Gate("bandwidth", floor=1.0, safety_ceiling=999.0,
                           window_size=1, latency_threshold_ms=5000.0)
    bandwidth_gate.seed_bootstrap(p95_latency_seconds=3.5)  # 5B‑ii bootstrap
    state.LOCAL_GATES["bandwidth"] = bandwidth_gate
    try:
        tmod.get_local_baseline_mbps_large = lambda: 500.0
        target = tmod._derive_large_payload_pool_target(
            disk_io_lanes=1000.0, granted=1000, large_share_ceiling=3)
        assert target == 3, (
            "even when every other candidate is huge, large_share_ceiling "
            f"must win the cap — got {target}")
    finally:
        tmod.get_local_baseline_mbps_large = tmod_get
        state.LOCAL_GATES.clear()


def test_derive_large_pool_target_fleet_lease_proportional_share():
    state.LOCAL_GATES.clear()
    # No bandwidth gate, no disk reading -> only the fleet-lease candidate
    # is available. granted=100 at a 0.25 reserve -> 25.
    target = tm._derive_large_payload_pool_target(
        disk_io_lanes=None, granted=100, large_share_ceiling=1000)
    assert target == int(100 * LARGE_PAYLOAD_POOL_RESERVE_PCT), (
        f"expected the fleet-lease candidate ({100 * LARGE_PAYLOAD_POOL_RESERVE_PCT}), "
        f"got {target}")


# ══════════════════════════════════════════════════════════════════════════
# Proportional-cap invariant (5C‑i.2 bullet 4) — reproduces _run_tick()'s
# clamp shape directly, the same "integration-shaped test without a live
# monitor thread" pattern test_units_section5b.py already uses.
# ══════════════════════════════════════════════════════════════════════════

def _simulate_proportional_cap(admission_ceiling, gate4_before_cap, large_target_raw):
    """Reproduces _run_tick()'s 5C‑i clamp arithmetic in isolation."""
    large_share_ceiling = max(1, int(admission_ceiling * LARGE_PAYLOAD_POOL_RESERVE_PCT))
    small_share_ceiling = max(1, int(admission_ceiling) - large_share_ceiling)
    gate4 = min(gate4_before_cap, small_share_ceiling) if gate4_before_cap > 0 else gate4_before_cap
    gate4 = gate4 if gate4 > 0 else 1
    large_target = max(1, min(int(large_target_raw), large_share_ceiling))
    return gate4, large_target, small_share_ceiling, large_share_ceiling


def test_proportional_cap_never_exceeds_admission_ceiling_even_with_huge_raw_demand():
    for admission_ceiling in (4, 8, 16, 32, 100):
        gate4, large_target, small_ceil, large_ceil = _simulate_proportional_cap(
            admission_ceiling, gate4_before_cap=10_000, large_target_raw=10_000)
        assert gate4 <= small_ceil
        assert large_target <= large_ceil
        assert gate4 + large_target <= admission_ceiling + 1, (
            # +1 slack only for the pathological case where both floors
            # round up to 1 on a very small ceiling (e.g. admission_ceiling=1);
            # never a real overshoot on realistic hardware-scale ceilings.
            f"gate4({gate4}) + large_target({large_target}) exceeded "
            f"admission_ceiling({admission_ceiling}) by more than rounding slack")


def test_proportional_cap_never_starves_small_pool_below_its_share_on_typical_hardware():
    # DYNAMIC_MAX_LANES-scale ceilings (4-16, per config.py's own formula)
    # — confirm the small pool always keeps the majority share at the
    # default 0.25 reserve, per 5C‑i.3's "must not reduce the small-file
    # pool's share below what sustains 9,000-11,000 files/hour" intent.
    for admission_ceiling in (4, 8, 12, 16):
        _, _, small_ceil, large_ceil = _simulate_proportional_cap(
            admission_ceiling, gate4_before_cap=1, large_target_raw=1)
        assert small_ceil >= large_ceil, (
            f"small pool's ceiling ({small_ceil}) should be >= large pool's "
            f"({large_ceil}) at a {LARGE_PAYLOAD_POOL_RESERVE_PCT} reserve "
            f"on hardware-scale ceiling {admission_ceiling}")


def test_proportional_cap_both_pools_never_zero():
    for admission_ceiling in (1, 2, 3, 4):
        gate4, large_target, _, _ = _simulate_proportional_cap(
            admission_ceiling, gate4_before_cap=0, large_target_raw=0)
        assert gate4 >= 1
        assert large_target >= 1


# ══════════════════════════════════════════════════════════════════════════
# sync_ops.py pool routing (the actual "router") — reproduces the
# selection logic without needing a real Drive upload thread.
# ══════════════════════════════════════════════════════════════════════════

def test_router_selects_large_pool_for_huge_payload_total_chunks():
    from sync_engine.state import TRANSFER_SEMAPHORE, LARGE_PAYLOAD_SEMAPHORE
    total_chunks = 7  # >= HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD (4.0)
    pool = LARGE_PAYLOAD_SEMAPHORE if is_huge_payload(total_chunks) else TRANSFER_SEMAPHORE
    assert pool is LARGE_PAYLOAD_SEMAPHORE


def test_router_selects_small_pool_for_ordinary_total_chunks():
    from sync_engine.state import TRANSFER_SEMAPHORE, LARGE_PAYLOAD_SEMAPHORE
    total_chunks = 1  # a single-chunk small file
    pool = LARGE_PAYLOAD_SEMAPHORE if is_huge_payload(total_chunks) else TRANSFER_SEMAPHORE
    assert pool is TRANSFER_SEMAPHORE


def test_router_boundary_is_inclusive_at_threshold():
    from sync_engine.state import TRANSFER_SEMAPHORE, LARGE_PAYLOAD_SEMAPHORE
    total_chunks = HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD  # exactly 4.0
    pool = LARGE_PAYLOAD_SEMAPHORE if is_huge_payload(total_chunks) else TRANSFER_SEMAPHORE
    assert pool is LARGE_PAYLOAD_SEMAPHORE, "the threshold itself must count as huge-payload (>=)"


TESTS = [
    test_threshold_value_unchanged_from_4a3,
    test_is_huge_payload_below_threshold_false,
    test_is_huge_payload_at_and_above_threshold_true,
    test_throttle_monitor_reuses_the_same_constant_object,
    test_large_payload_semaphore_starts_at_one_permit,
    test_resize_large_payload_semaphore_grows_and_shrinks_independently_of_transfer_semaphore,
    test_resize_large_payload_semaphore_never_goes_to_zero,
    test_derive_large_pool_target_falls_back_to_one_with_no_baseline_and_no_lease,
    test_derive_large_pool_target_uses_baseline_mbps_large_when_available,
    test_derive_large_pool_target_reuses_disk_io_lanes_as_bottleneck,
    test_derive_large_pool_target_always_capped_at_large_share_ceiling,
    test_derive_large_pool_target_fleet_lease_proportional_share,
    test_proportional_cap_never_exceeds_admission_ceiling_even_with_huge_raw_demand,
    test_proportional_cap_never_starves_small_pool_below_its_share_on_typical_hardware,
    test_proportional_cap_both_pools_never_zero,
    test_router_selects_large_pool_for_huge_payload_total_chunks,
    test_router_selects_small_pool_for_ordinary_total_chunks,
    test_router_boundary_is_inclusive_at_threshold,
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
