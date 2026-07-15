"""
tests/test_gate_section2.py
────────────────────────────
Unit tests for sync_engine.gate.Gate's windowed AIMD math, with mocked
sensor data (no real CPU/RAM/Drive/disk calls) — this is guide Table 17,
rollout step 2: "Implement Gate class, unit test AIMD math in isolation
(mock sensors) | Windowed increase/decrease logic matches 2.5 exactly."

Standalone script (no pytest dependency) — run with:
    python tests/test_gate_section2.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
from pathlib import Path

# Make sync_engine importable when run directly from the project root or
# from within tests/.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import Gate, _percentile  # noqa: E402


def _fresh_gate(**overrides):
    kwargs = dict(name="admission", floor=4.0, safety_ceiling=32.0,
                   window_size=5, increase_step_pct=0.10,
                   decrease_factor=0.5, cooldown_ticks=2,
                   latency_threshold_ms=100.0)
    kwargs.update(overrides)
    return Gate(**kwargs)


def test_percentile_helper():
    assert _percentile([], 95) == 0.0
    assert _percentile([10], 95) == 10
    assert _percentile([1, 2, 3, 4, 5], 100) == 5
    # nearest-rank p95 of 20 evenly spaced values should sit near the top
    values = list(range(1, 21))
    p95 = _percentile(values, 95)
    assert p95 >= 19, f"expected p95 near the top of the range, got {p95}"


def test_holds_steady_when_window_not_full():
    g = _fresh_gate()
    for _ in range(g.window.maxlen - 1):
        result = g.evaluate()
        assert result == g.floor, "must hold at floor until window is full"
    assert len(g.window) == 0, "evaluate() must not itself add samples"


def test_clean_window_increases_relative_step():
    g = _fresh_gate()
    for _ in range(g.window.maxlen):
        g.record_sample(ok=True, latency_ms=5.0)
    before = g.current_limit
    after = g.evaluate()
    expected = min(g.safety_ceiling, before * (1 + g.increase_step_pct))
    assert abs(after - expected) < 1e-9, f"expected {expected}, got {after}"
    assert after > before, "clean window must increase current_limit"


def test_single_failure_does_not_decrease():
    """Anti-thrash rule: ONE bad sample must never trigger a decrease."""
    g = _fresh_gate()
    for i in range(g.window.maxlen):
        g.record_sample(ok=(i != 0), latency_ms=5.0)  # exactly one failure
    before = g.current_limit
    after = g.evaluate()
    assert after > before, ("a single failure must not cause a decrease — "
                             "guide 2.5 requires >=2 corroborating signals")


def test_two_failures_trigger_decrease_and_cooldown():
    g = _fresh_gate()
    for i in range(g.window.maxlen):
        g.record_sample(ok=(i >= 2), latency_ms=5.0)  # two failures
    before = g.current_limit
    after = g.evaluate()
    expected = max(g.floor, before * g.decrease_factor)
    assert abs(after - expected) < 1e-9, f"expected {expected}, got {after}"
    assert g._cooldown_remaining == g.cooldown_ticks

    # During cooldown, evaluate() must hold steady regardless of new samples.
    for _ in range(g.cooldown_ticks):
        held = g.evaluate()
        assert held == after, "must hold current_limit steady during cooldown"


def test_high_p95_latency_triggers_decrease_even_with_zero_failures():
    g = _fresh_gate()
    # First climb above the floor with clean samples, so a subsequent
    # decrease is actually observable (decreasing while current_limit
    # already equals floor is a no-op clamp, not a useful signal).
    for _ in range(g.window.maxlen):
        g.record_sample(ok=True, latency_ms=5.0)
    g.evaluate()
    assert g.current_limit > g.floor, "setup failed: gate did not climb"

    # New window: all "ok", but latency blows past latency_threshold_ms.
    g.window.clear()
    for _ in range(g.window.maxlen):
        g.record_sample(ok=True, latency_ms=500.0)
    before = g.current_limit
    after = g.evaluate()
    assert after < before, "p95 over threshold must trigger a decrease"
    assert g._cooldown_remaining == g.cooldown_ticks, "decrease must engage cooldown"


def test_never_exceeds_safety_ceiling():
    g = _fresh_gate(floor=30.0, safety_ceiling=32.0, window_size=3)
    for _ in range(20):
        g.window.clear()
        for _ in range(g.window.maxlen):
            g.record_sample(ok=True, latency_ms=1.0)
        g.evaluate()
    assert g.current_limit <= g.safety_ceiling + 1e-9


def test_never_drops_below_floor():
    g = _fresh_gate(floor=4.0, safety_ceiling=32.0, window_size=2, cooldown_ticks=0)
    for _ in range(20):
        g.window.clear()
        g.record_sample(ok=False, latency_ms=1.0)
        g.record_sample(ok=False, latency_ms=1.0)
        g.evaluate()
    assert g.current_limit >= g.floor - 1e-9


def test_floor_greater_than_ceiling_is_clamped_defensively():
    g = Gate(name="admission", floor=50.0, safety_ceiling=10.0)
    assert g.safety_ceiling == g.floor == 50.0, (
        "a miscalibrated floor>ceiling must be clamped, not silently kept inverted")


TESTS = [
    test_percentile_helper,
    test_holds_steady_when_window_not_full,
    test_clean_window_increases_relative_step,
    test_single_failure_does_not_decrease,
    test_two_failures_trigger_decrease_and_cooldown,
    test_high_p95_latency_triggers_decrease_even_with_zero_failures,
    test_never_exceeds_safety_ceiling,
    test_never_drops_below_floor,
    test_floor_greater_than_ceiling_is_clamped_defensively,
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
