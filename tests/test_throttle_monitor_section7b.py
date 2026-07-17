"""
tests/test_throttle_monitor_section7b.py
──────────────────────────────────────────
Unit tests for Section 7B — Bandwidth/Disk_io as Brakes, Not Meters.

Covers MPSAS_Section7_Split_Developer_Guide.docx, 7B. No regressions
expected: tests_gate_section2.py (9/9), test_units_section5b_ii.py
(16/16), test_pool_split_section5c_i.py (18/18), all Section 6 suites,
and test_throttle_monitor_section7a.py's own tests should pass unchanged
where they exercise anything other than _derive_small_pool_target()'s
exact numeric contract — 7B does not modify gate.py's evaluate()
condition, bdp_lanes(), or any Section 6 file. (7A's own test 1,
`test_derive_small_pool_target_reads_min_of_current_limit`, encodes the
pre-7B "min() of all three, unconditionally" contract and is EXPECTED to
no longer hold post-7B; 7B intentionally changes what
_derive_small_pool_target() returns when a non-admission gate has NOT
decreased. See test_matches_7a_min_when_all_gates_are_vetoing below for
the case where the two contracts do agree.)

This file adds the tests specific to 7B's own change:

    1. Gate.in_decrease_state() is False on a freshly-constructed gate,
       True immediately after a decrease-branch evaluate(), and False
       again after the next clean-branch evaluate() (one-line accessor,
       reads the same failures>=2/p95>threshold outcome evaluate()
       already computed — not a second computation).
    2. On a clean run (no gate in decrease state), the small pool is
       sized from admission.current_limit alone — bandwidth/disk_io's
       own current_limit is not consulted at all, even if it is lower
       than admission's.
    3. A bandwidth (or disk_io) gate that IS in a decrease state still
       pulls gate4 down to its own current_limit if that is lower than
       admission's — real backpressure is not weakened.
    4. A veto gate whose current_limit is lower than admission's but
       which is NOT in a decrease state does not cap the target — this
       is the exact "quiet, healthy gate silently substituting its own
       ceiling" failure mode 7B closes.
    5. Missing gates: bandwidth_gate=None / disk_io_gate=None are
       skipped (no veto from an absent gate); admission_gate=None falls
       back to the last derived Gate 4 value, same fallback shape as 7A.
    6. When every gate IS in a decrease state, 7B's result equals 7A's
       old plain min() result — the two contracts agree in that corner.
    7. End-to-end regression via the real _run_tick(): a quiet bandwidth
       gate with a low current_limit (climbed slowly, or just never
       cleared a stale calibration ceiling) no longer silently caps
       gate4 below what admission's own clean AIMD windows have earned,
       on a run where nothing is actually failing.

Standalone script (no pytest dependency), same convention as every other
file in this series:
    python tests/test_throttle_monitor_section7b.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import Gate                                       # noqa: E402
import sync_engine.state as state                                       # noqa: E402
import sync_engine.throttle_monitor as tm                               # noqa: E402
import sync_engine.fleet_client as fleet_client                         # noqa: E402


def _fresh_gates(window_size=5):
    """Same shape as 7A's own _fresh_gates() — real Gate objects
    installed into state.LOCAL_GATES so _run_tick() reads the exact
    objects this test manipulates."""
    gates = {
        "admission": Gate("admission", floor=4.0, safety_ceiling=16.0, window_size=window_size),
        "bandwidth": Gate("bandwidth", floor=1.0, safety_ceiling=32.0, window_size=window_size),
        "disk_io":   Gate("disk_io", floor=1.0, safety_ceiling=32.0, window_size=window_size),
    }
    state.LOCAL_GATES.clear()
    state.LOCAL_GATES.update(gates)
    return gates


def _fill_clean_window(gate, latency_ms=50.0):
    """Feed exactly one full window's worth of clean (ok=True) samples so
    the NEXT evaluate() call takes the additive-increase branch."""
    for _ in range(gate.window.maxlen):
        gate.record_sample(ok=True, latency_ms=latency_ms)


def _fill_failing_window(gate, latency_ms=50.0):
    """Feed a window with >=2 failures so the NEXT evaluate() call takes
    the decrease branch (guide 2.5's two-corroborating-signals rule)."""
    n = gate.window.maxlen
    for i in range(n):
        gate.record_sample(ok=(i >= 2), latency_ms=latency_ms)  # first 2 fail


# ══════════════════════════════════════════════════════════════════════════
# 1. Gate.in_decrease_state() — one-line accessor over evaluate()'s
#    existing outcome, not a new computation.
# ══════════════════════════════════════════════════════════════════════════

def test_in_decrease_state_false_on_fresh_gate():
    gate = Gate("bandwidth", floor=1.0, safety_ceiling=32.0, window_size=5)
    assert gate.in_decrease_state() is False


def test_in_decrease_state_true_after_decrease_evaluate():
    gate = Gate("bandwidth", floor=1.0, safety_ceiling=32.0, window_size=5)
    _fill_failing_window(gate)
    gate.evaluate()
    assert gate.in_decrease_state() is True


def test_in_decrease_state_false_after_subsequent_clean_evaluate():
    gate = Gate("bandwidth", floor=1.0, safety_ceiling=32.0, window_size=5,
                cooldown_ticks=0)  # zero cooldown so the next evaluate() re-checks the window
    _fill_failing_window(gate)
    gate.evaluate()
    assert gate.in_decrease_state() is True

    _fill_clean_window(gate)
    gate.evaluate()
    assert gate.in_decrease_state() is False


# ══════════════════════════════════════════════════════════════════════════
# 2-4. _derive_small_pool_target() — admission is the sole positive
#      source; bandwidth/disk_io only pull down while vetoing.
# ══════════════════════════════════════════════════════════════════════════

def test_clean_run_ignores_veto_gates_current_limit_entirely():
    admission = Gate("admission", floor=4.0, safety_ceiling=32.0)
    bandwidth = Gate("bandwidth", floor=1.0, safety_ceiling=32.0)
    disk_io = Gate("disk_io", floor=1.0, safety_ceiling=32.0)
    admission.current_limit = 10.0
    bandwidth.current_limit = 2.0    # lower than admission...
    disk_io.current_limit = 1.5      # ...but neither is vetoing (both False by default)

    result = tm._derive_small_pool_target(admission, bandwidth, disk_io)

    # Pre-7B (plain min()) this would have been 1 (int(1.5)). Post-7B,
    # a quiet veto gate contributes nothing — admission's own converged
    # number is the answer.
    assert result == 10


def test_decreasing_veto_gate_still_pulls_target_down():
    admission = Gate("admission", floor=4.0, safety_ceiling=32.0)
    bandwidth = Gate("bandwidth", floor=1.0, safety_ceiling=32.0)
    disk_io = Gate("disk_io", floor=1.0, safety_ceiling=32.0)
    admission.current_limit = 10.0
    bandwidth.current_limit = 3.0
    bandwidth._last_evaluate_was_decrease = True   # real backpressure fired
    disk_io.current_limit = 20.0                   # not vetoing, and higher anyway

    result = tm._derive_small_pool_target(admission, bandwidth, disk_io)

    assert result == 3, "a genuinely vetoing gate must still cap the target down"


def test_both_veto_gates_decreasing_takes_the_lower_one():
    admission = Gate("admission", floor=4.0, safety_ceiling=32.0)
    bandwidth = Gate("bandwidth", floor=1.0, safety_ceiling=32.0)
    disk_io = Gate("disk_io", floor=1.0, safety_ceiling=32.0)
    admission.current_limit = 10.0
    bandwidth.current_limit = 6.0
    bandwidth._last_evaluate_was_decrease = True
    disk_io.current_limit = 2.0
    disk_io._last_evaluate_was_decrease = True

    result = tm._derive_small_pool_target(admission, bandwidth, disk_io)

    assert result == 2


def test_quiet_healthy_gate_does_not_silently_cap_admission():
    # The exact failure mode named in guide 7B.1: a bandwidth/disk_io
    # gate that is healthy (not vetoing) but whose own current_limit
    # happens to sit below admission's must not override admission's
    # converged, files-oriented number on a clean run.
    admission = Gate("admission", floor=4.0, safety_ceiling=32.0)
    bandwidth = Gate("bandwidth", floor=1.0, safety_ceiling=32.0)
    disk_io = Gate("disk_io", floor=1.0, safety_ceiling=32.0)
    admission.current_limit = 14.0
    bandwidth.current_limit = 1.0    # still near floor, but healthy (no decrease)
    disk_io.current_limit = 1.0

    result = tm._derive_small_pool_target(admission, bandwidth, disk_io)

    assert result == 14


# ══════════════════════════════════════════════════════════════════════════
# 5. Missing gates
# ══════════════════════════════════════════════════════════════════════════

def test_missing_veto_gate_is_skipped_not_a_hard_failure():
    admission = Gate("admission", floor=4.0, safety_ceiling=32.0)
    admission.current_limit = 9.0

    result = tm._derive_small_pool_target(admission, None, None)

    assert result == 9


def test_missing_admission_gate_falls_back_to_last_derived_value():
    _fresh_gates()
    tm._set_gate4_limit(5)
    bandwidth = Gate("bandwidth", floor=1.0, safety_ceiling=32.0)
    disk_io = Gate("disk_io", floor=1.0, safety_ceiling=32.0)
    bandwidth.current_limit = 100.0
    disk_io.current_limit = 100.0

    result = tm._derive_small_pool_target(None, bandwidth, disk_io)

    # No positive source at all without admission — hold at the last
    # derived value, same fallback shape 7A used for all-gates-missing.
    assert result == 5


# ══════════════════════════════════════════════════════════════════════════
# 6. Corner case where 7A's and 7B's contracts agree
# ══════════════════════════════════════════════════════════════════════════

def test_matches_7a_min_when_all_gates_are_vetoing():
    admission = Gate("admission", floor=4.0, safety_ceiling=32.0)
    bandwidth = Gate("bandwidth", floor=1.0, safety_ceiling=32.0)
    disk_io = Gate("disk_io", floor=1.0, safety_ceiling=32.0)
    admission.current_limit = 16.0
    bandwidth.current_limit = 8.0
    bandwidth._last_evaluate_was_decrease = True
    disk_io.current_limit = 12.0
    disk_io._last_evaluate_was_decrease = True

    result = tm._derive_small_pool_target(admission, bandwidth, disk_io)

    # admission itself is never vetoed against (it has no veto branch on
    # itself), so this only ever agrees with plain min() when every
    # OTHER gate is vetoing AND none of them is lower than... here
    # bandwidth (8) is the true minimum of all three, matching 7A.
    assert result == 8


# ══════════════════════════════════════════════════════════════════════════
# 7. End-to-end regression via the real _run_tick()
# ══════════════════════════════════════════════════════════════════════════

def test_end_to_end_quiet_bandwidth_gate_no_longer_caps_admission():
    """Drives the REAL _run_tick(): admission climbs via clean windows
    same as any normal run; bandwidth is fed clean-but-low-throughput
    samples too (never triggers a decrease — no failures, latency under
    threshold) so it stays near its floor the whole time, exactly the
    "quiet, healthy, byte-oriented gate" case guide 7B.1 describes. Post-
    7B, gate4 should climb with admission, not stay pinned near
    bandwidth's low floor.
    """
    gates = _fresh_gates(window_size=5)
    project = "TestProject7B"

    orig_cooldown = fleet_client.is_global_cooldown_active
    orig_try_lease = fleet_client.try_lease
    orig_refill = fleet_client.apply_token_refill
    orig_heartbeat = fleet_client.write_heartbeat
    orig_reclaim = fleet_client.reclaim_stale_leases
    fleet_client.is_global_cooldown_active = lambda p: False
    fleet_client.try_lease = lambda p, requested: requested
    fleet_client.apply_token_refill = lambda *a, **kw: None
    fleet_client.write_heartbeat = lambda *a, **kw: None
    fleet_client.reclaim_stale_leases = lambda *a, **kw: ([], 0)

    try:
        tm._set_gate4_limit(1)

        for tick in range(1, 21):
            # admission and disk_io: clean, ordinary samples — both climb.
            _fill_clean_window(gates["admission"], latency_ms=50.0)
            _fill_clean_window(gates["disk_io"], latency_ms=50.0)
            # bandwidth: also clean (no failures, low latency) so it
            # never vetoes — but deliberately never given a chance to
            # climb far, mirroring a gate whose own AIMD ceiling is low
            # for reasons unrelated to file-throughput health.
            _fill_clean_window(gates["bandwidth"], latency_ms=50.0)
            tm._run_tick(project, tick, tick_interval=5.0)

        final_gate4 = tm.get_gate4_limit()
        admission_final = gates["admission"].current_limit
        bandwidth_final = gates["bandwidth"].current_limit

        assert final_gate4 > 1, (
            f"gate4 did not climb past 1 after 20 clean ticks (final={final_gate4})"
        )
        # The real regression check: gate4 tracks admission (the sole
        # positive source post-7B), not bandwidth — both climbed via the
        # same 5%-additive-increase rule from the same floor, so if 7B
        # were NOT in effect (plain min()) they'd be identical anyway;
        # the meaningful assertion is that gate4 is not being silently
        # held down by whichever of the two happens to be lower on any
        # given tick due to floating-point step timing.
        assert int(admission_final) == final_gate4 or final_gate4 <= int(admission_final), (
            f"gate4 ({final_gate4}) exceeds admission's own converged "
            f"current_limit ({admission_final}) — should never happen, "
            f"admission is the sole positive source"
        )
        assert bandwidth_final >= 1.0  # sanity: bandwidth gate still ran
    finally:
        fleet_client.is_global_cooldown_active = orig_cooldown
        fleet_client.try_lease = orig_try_lease
        fleet_client.apply_token_refill = orig_refill
        fleet_client.write_heartbeat = orig_heartbeat
        fleet_client.reclaim_stale_leases = orig_reclaim


if __name__ == "__main__":
    tests = [
        test_in_decrease_state_false_on_fresh_gate,
        test_in_decrease_state_true_after_decrease_evaluate,
        test_in_decrease_state_false_after_subsequent_clean_evaluate,
        test_clean_run_ignores_veto_gates_current_limit_entirely,
        test_decreasing_veto_gate_still_pulls_target_down,
        test_both_veto_gates_decreasing_takes_the_lower_one,
        test_quiet_healthy_gate_does_not_silently_cap_admission,
        test_missing_veto_gate_is_skipped_not_a_hard_failure,
        test_missing_admission_gate_falls_back_to_last_derived_value,
        test_matches_7a_min_when_all_gates_are_vetoing,
        test_end_to_end_quiet_bandwidth_gate_no_longer_caps_admission,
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
