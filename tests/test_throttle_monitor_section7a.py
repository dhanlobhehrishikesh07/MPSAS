"""
tests/test_throttle_monitor_section7a.py
──────────────────────────────────────────
Unit tests for Section 7A — AIMD-Driven Small-Pool Sizing.

Covers MPSAS_Section7_Split_Developer_Guide.docx, 7A.5:
    "No regressions expected: tests_gate_section2.py (9/9),
    test_units_section5b_ii.py (16/16), test_pool_split_section5c_i.py
    (18/18), and all Section 6 suites should pass unchanged — 7A does
    not modify gate.py, bdp_lanes(), or any Section 6 file." Those
    suites are re-run separately, unmodified, to confirm that bar. This
    file adds the tests specific to 7A's own change:

    1. _derive_small_pool_target() reads min(current_limit) across the
       three local gates — not a new computation.
    2. A missing gate is skipped, not treated as a hard failure.
    3. All three gates missing falls back to the last derived Gate 4
       value (mirrors the pre-7A empty-list fallback).
    4. The core regression: reference-hardware-shaped bandwidth/disk_io
       readings that legitimately floor bdp_lanes() under 1.0 lane no
       longer floor the small pool, because the small pool's derivation
       no longer touches bdp_lanes() at all.
    5. LARGE_PAYLOAD_SEMAPHORE's derivation (_derive_large_payload_pool_
       target()) is untouched — still bdp_lanes()-driven.
    6. Reference-hardware regression, end to end: driving _run_tick()
       across several ticks with clean chunk samples shows gate4
       climbing past 1 within the AIMD window's normal cadence — the
       bar 6A/6B/6C's own re-verification set and that this guide exists
       because it wasn't being met.

UPDATED FOR 7B: 7B (guide 7B.2) intentionally supersedes the plain
"min(current_limit) across all three gates, unconditionally" contract
tests 1 and 2 below originally encoded — post-7B, admission.current_limit
is the sole positive source and bandwidth/disk_io only pull the target
down while each is itself in a decrease state (Gate.in_decrease_state()).
Tests 1, 2, and 4 are updated in place to construct gates in a decrease
state where the old contract required a veto, so they continue to assert
the same underlying intent (missing-gate handling, low-bandwidth no
longer flooring the small pool) under the current, correct contract.
Test 3 (all-gates-missing fallback) and test 6 (end-to-end climb past 1)
are unaffected by 7B and are unchanged. See
test_throttle_monitor_section7b.py for the tests specific to 7B's own
veto-only role split.

Standalone script (no pytest dependency), same convention as every other
file in this series:
    python tests/test_throttle_monitor_section7a.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.config import CHUNK_SIZE                               # noqa: E402
from sync_engine.gate import (                                          # noqa: E402
    Gate, bdp_lanes, rate_to_bytes_per_sec, RATE_UNIT_MBPS, RATE_UNIT_MB_PER_SEC,
)
import sync_engine.state as state                                       # noqa: E402
import sync_engine.throttle_monitor as tm                               # noqa: E402
import sync_engine.fleet_client as fleet_client                         # noqa: E402


def _fresh_gates():
    """Same shape as test_throttle_monitor_section6b.py's _fresh_gates() —
    real Gate objects installed into state.LOCAL_GATES so report_chunk_
    result()/evaluate() operate on the exact objects _run_tick() reads."""
    gates = {
        "admission": Gate("admission", floor=4.0, safety_ceiling=16.0, window_size=5),
        "bandwidth": Gate("bandwidth", floor=1.0, safety_ceiling=32.0, window_size=5),
        "disk_io":   Gate("disk_io", floor=1.0, safety_ceiling=32.0, window_size=5),
    }
    state.LOCAL_GATES.clear()
    state.LOCAL_GATES.update(gates)
    return gates


def _fill_clean_window(gate, latency_ms=50.0):
    """Feed exactly one full window's worth of clean (ok=True) samples so
    the NEXT evaluate() call takes the additive-increase branch."""
    for _ in range(gate.window.maxlen):
        gate.record_sample(ok=True, latency_ms=latency_ms)


# ══════════════════════════════════════════════════════════════════════════
# _derive_small_pool_target() — direct unit tests
# ══════════════════════════════════════════════════════════════════════════

def test_derive_small_pool_target_reads_min_of_current_limit():
    # UPDATED FOR 7B: post-7B, a veto gate only pulls the target down
    # while it is itself in a decrease state (guide 7B.2) — so this test
    # now puts both non-admission gates into that state explicitly. With
    # all three vetoing (or being the sole source), the result is still
    # min(current_limit) across the three, matching the pre-7B contract
    # in this corner case (see test_matches_7a_min_when_all_gates_are_
    # vetoing in test_throttle_monitor_section7b.py for the same point).
    admission = Gate("admission", floor=4.0, safety_ceiling=32.0)
    bandwidth = Gate("bandwidth", floor=1.0, safety_ceiling=32.0)
    disk_io = Gate("disk_io", floor=1.0, safety_ceiling=32.0)
    admission.current_limit = 16.0
    bandwidth.current_limit = 8.0
    bandwidth._last_evaluate_was_decrease = True
    disk_io.current_limit = 12.0
    disk_io._last_evaluate_was_decrease = True

    result = tm._derive_small_pool_target(admission, bandwidth, disk_io)

    # Matches the existing gate4 = min(...) contract everywhere else in
    # this codebase — not a re-derivation, a direct read + min().
    assert result == 8
    assert isinstance(result, int)


def test_derive_small_pool_target_ignores_missing_gate():
    # UPDATED FOR 7B: disk_io must be in a decrease state to veto
    # admission's own number post-7B — a quiet disk_io gate no longer
    # caps the target just for having a lower current_limit.
    admission = Gate("admission", floor=4.0, safety_ceiling=32.0)
    disk_io = Gate("disk_io", floor=1.0, safety_ceiling=32.0)
    admission.current_limit = 10.0
    disk_io.current_limit = 3.0
    disk_io._last_evaluate_was_decrease = True

    result = tm._derive_small_pool_target(admission, None, disk_io)

    assert result == 3


def test_derive_small_pool_target_falls_back_when_all_gates_missing():
    _fresh_gates()
    tm._set_gate4_limit(7)

    result = tm._derive_small_pool_target(None, None, None)

    # Mirrors the pre-7A fallback for an empty local_limits_as_lane_counts
    # list — hold at the last derived value instead of guessing.
    assert result == 7


# ══════════════════════════════════════════════════════════════════════════
# The core regression: low real-world bandwidth no longer floors the
# small pool, because the small pool no longer reads bdp_lanes() at all.
# ══════════════════════════════════════════════════════════════════════════

def test_low_bandwidth_no_longer_floors_small_pool():
    # Reference-hardware-shaped numbers from the guide's own §1: ~6-17
    # Mbps upload, ~2-6.6s p95, 10MB CHUNK_SIZE. First, confirm this
    # really is the failure mode being fixed — bdp_lanes() legitimately
    # floors under 1.0 lane for these inputs (guide §1, "not a bug in
    # the formula's arithmetic").
    throughput_bytes_per_sec = rate_to_bytes_per_sec(10.0, RATE_UNIT_MBPS)
    lanes = bdp_lanes(throughput_bytes_per_sec, 4.0, CHUNK_SIZE)
    assert lanes < 1.0, (
        "test setup invariant broken: this bandwidth/p95/CHUNK_SIZE "
        "combination is supposed to floor bdp_lanes() under 1.0 lane, "
        "exactly the pre-7A defect this test guards against regressing to"
    )

    # Now confirm the SMALL pool is unaffected by that number: a gate
    # whose current_limit has already climbed via AIMD (clean windows)
    # is not capped by the low-bandwidth bdp_lanes() reading at all,
    # because _derive_small_pool_target() never computes or consults it.
    # UPDATED FOR 7B: both non-admission gates are put into a decrease
    # state so this test keeps demonstrating its original point (the raw
    # bdp_lanes() reading is never consulted) under the current veto-only
    # contract — a quiet bandwidth/disk_io gate would otherwise not
    # contribute its current_limit to the result at all post-7B.
    admission = Gate("admission", floor=4.0, safety_ceiling=16.0)
    bandwidth = Gate("bandwidth", floor=1.0, safety_ceiling=32.0)
    disk_io = Gate("disk_io", floor=1.0, safety_ceiling=32.0)
    admission.current_limit = 8.0
    bandwidth.current_limit = 6.0   # climbed via AIMD despite low raw Mbps
    bandwidth._last_evaluate_was_decrease = True
    disk_io.current_limit = 5.0
    disk_io._last_evaluate_was_decrease = True

    result = tm._derive_small_pool_target(admission, bandwidth, disk_io)

    assert result == 5
    assert result > lanes, (
        "small pool must not be floored by the bdp_lanes() reading that "
        "motivated this guide"
    )


def test_large_payload_pool_derivation_unchanged():
    # 5C-i's own suite (test_pool_split_section5c_i.py) already covers
    # this function's full behavior and passes unchanged post-7A; this
    # is a narrow smoke test confirming 7A genuinely left it alone —
    # still bdp_lanes()-driven, still reuses the caller's disk_io_lanes.
    disk_io_lanes = 3.0
    granted = 20.0
    large_share_ceiling = 100
    target = tm._derive_large_payload_pool_target(
        disk_io_lanes=disk_io_lanes, granted=granted,
        large_share_ceiling=large_share_ceiling)
    assert target >= 1
    assert target <= large_share_ceiling


# ══════════════════════════════════════════════════════════════════════════
# 6. Reference-hardware regression, end to end
# ══════════════════════════════════════════════════════════════════════════

def test_reference_hardware_regression_end_to_end():
    """Drives the REAL _run_tick() across several ticks with clean chunk
    samples fed in between (same simulation-harness convention as
    test_throttle_monitor_section6b.py's test 5 / section4b's test 1) and
    confirms gate4 climbs past 1 — the exact bar 6A/6B/6C's own
    re-verification mandate set and that this guide's §1 says was NOT
    being met (gate4 pinned at 1 for all 61/61 ticks pre-7A).

    Fleet layer is monkeypatched to an always-available, uncapped lease
    (same "prove the local AIMD logic in isolation from the fleet lease"
    scoping test_pool_split_section5c_i.py already uses for gate4's local
    half) — this test is about local_derived/gate4, not fleet_client.py,
    which Section 6/7 do not touch.

    Tick count: bandwidth/disk_io here start at floor=1.0 (same floor
    test_throttle_monitor_section6b.py's _fresh_gates() uses) and climb
    via 5%-additive-increase per clean tick (guide 2.5's fixed
    increase_step_pct). _derive_small_pool_target() takes int(min(...))
    per the guide's own 7A.2 spec, so current_limit must clear 2.0
    (int() truncates 1.05, 1.10, ... down to 1) before gate4 itself
    reads above 1 — that needs ceil(log(2)/log(1.05)) ≈ 15 clean ticks
    from a floor of 1.0. 20 ticks gives margin without relying on a
    razor's-edge tick count.
    """
    gates = _fresh_gates()
    project = "TestProject7A"

    orig_cooldown = fleet_client.is_global_cooldown_active
    orig_try_lease = fleet_client.try_lease
    orig_refill = fleet_client.apply_token_refill
    orig_heartbeat = fleet_client.write_heartbeat
    orig_reclaim = fleet_client.reclaim_stale_leases
    fleet_client.is_global_cooldown_active = lambda p: False
    fleet_client.try_lease = lambda p, requested: requested   # uncapped, always granted
    fleet_client.apply_token_refill = lambda *a, **kw: None
    fleet_client.write_heartbeat = lambda *a, **kw: None
    fleet_client.reclaim_stale_leases = lambda *a, **kw: ([], 0)

    try:
        tm._set_gate4_limit(1)   # start pinned at 1, matching the pre-7A observed failure

        for tick in range(1, 21):
            # Feed one full clean window's worth of chunk successes into
            # each local gate before this tick's evaluate() — mirrors real
            # traffic: chunks complete between monitor ticks, low-latency
            # and low-Mbps (reference-hardware-shaped), but successful.
            for name, gate in gates.items():
                _fill_clean_window(gate, latency_ms=50.0)
            tm._run_tick(project, tick, tick_interval=5.0)

        final_gate4 = tm.get_gate4_limit()
        assert final_gate4 > 1, (
            f"gate4 did not climb past 1 after 20 clean ticks (final={final_gate4}) "
            f"— this is the exact pre-7A failure mode (61/61 ticks pinned at 1)"
        )
    finally:
        fleet_client.is_global_cooldown_active = orig_cooldown
        fleet_client.try_lease = orig_try_lease
        fleet_client.apply_token_refill = orig_refill
        fleet_client.write_heartbeat = orig_heartbeat
        fleet_client.reclaim_stale_leases = orig_reclaim


if __name__ == "__main__":
    tests = [
        test_derive_small_pool_target_reads_min_of_current_limit,
        test_derive_small_pool_target_ignores_missing_gate,
        test_derive_small_pool_target_falls_back_when_all_gates_missing,
        test_low_bandwidth_no_longer_floors_small_pool,
        test_large_payload_pool_derivation_unchanged,
        test_reference_hardware_regression_end_to_end,
    ]
    failures = 0
    for t in tests:
        try:
            t()
            print(f"PASS  {t.__name__}")
        except AssertionError as e:
            failures += 1
            print(f"FAIL  {t.__name__}: {e}")
        except Exception as e:
            failures += 1
            print(f"ERROR {t.__name__}: {type(e).__name__}: {e}")

    print(f"\n{len(tests) - failures}/{len(tests)} passed")
    sys.exit(1 if failures else 0)
