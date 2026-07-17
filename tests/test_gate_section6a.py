"""
tests/test_gate_section6a.py
────────────────────────────
Unit tests for Section 6A — EWMA Confidence-Weighted P95 Estimator.

Covers the 5 tests required by MPSAS_Section6_Split_Developer_Guide.docx
before 6A ships:
    1. Zero-sample cold start
    2. Convergence monotonicity
    3. Sparse-sample regression (the actual reference-hardware bug)
    4. Full-window fallback unchanged (no regression vs. 5B-ii)
    5. No bootstrap available

Standalone script (no pytest dependency) — run with:
    python tests/test_gate_section6a.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import Gate  # noqa: E402


def _fresh_gate(**overrides):
    kwargs = dict(name="bandwidth", floor=1.0, safety_ceiling=64.0,
                   window_size=20, increase_step_pct=0.05,
                   decrease_factor=0.5, cooldown_ticks=3,
                   latency_threshold_ms=5000.0, ewma_alpha=0.15)
    kwargs.update(overrides)
    return Gate(**kwargs)


def test_zero_sample_cold_start():
    g = _fresh_gate()
    g.seed_bootstrap(6.063)
    assert g.samples_seen == 0
    result = g.current_p95_latency_seconds()
    assert result == g.bootstrap_p95_latency_seconds == 6.063, (
        f"expected exact bootstrap value at n=0, got {result}")


def test_convergence_monotonicity():
    g = _fresh_gate()
    g.seed_bootstrap(6.063)
    # constant-latency sample stream, well below window_size so we stay
    # in the blended (not full-window) branch throughout
    constant_latency_ms = 1000.0  # 1.0s -> below the 6.063s bootstrap seed
    prev_seed_weight = 1.0
    prev_blended = g.current_p95_latency_seconds()
    for n in range(1, g.window.maxlen):
        g.record_sample(ok=True, latency_ms=constant_latency_ms)
        seed_weight = (1.0 - g.ewma_alpha) ** g.samples_seen
        blended = g.current_p95_latency_seconds()
        assert seed_weight < prev_seed_weight, (
            f"seed_weight must strictly decrease every call (n={n})")
        # moving monotonically toward the sample value (1.0s), i.e. down,
        # never oscillating back up above the previous blended value
        assert blended <= prev_blended, (
            f"blended value must move monotonically toward the sample "
            f"value, never oscillate away from it (n={n}): "
            f"prev={prev_blended} now={blended}")
        prev_seed_weight = seed_weight
        prev_blended = blended


def test_sparse_sample_regression_actual_bug():
    # Mirrors the ~19-minute reference-hardware run: exactly 4 samples,
    # a stale bootstrap seed, window never fills (window_size=20).
    g = _fresh_gate()
    stale_bootstrap = 6.063
    g.seed_bootstrap(stale_bootstrap)
    for _ in range(4):
        g.record_sample(ok=True, latency_ms=500.0)  # 0.5s real samples
    assert len(g.window) < g.window.maxlen, "window must not be full (regression precondition)"
    blended = g.current_p95_latency_seconds()
    pct_diff = abs(blended - stale_bootstrap) / stale_bootstrap
    assert pct_diff > 0.40, (
        f"with only 4 sparse samples the blended p95 must already differ "
        f"from the raw stale bootstrap by >40% (this is the exact frozen-"
        f"estimate bug 6A fixes) — got {pct_diff:.1%} (blended={blended:.3f}, "
        f"bootstrap={stale_bootstrap})")


def test_full_window_fallback_unchanged():
    g = _fresh_gate()
    g.seed_bootstrap(6.063)
    for _ in range(g.window.maxlen):
        g.record_sample(ok=True, latency_ms=2110.0)
    assert len(g.window) == g.window.maxlen
    # evaluate() is what refreshes self.p95_latency_ms (5B-ii behavior,
    # untouched by 6A) -- call it once to populate it, same as the
    # monitor loop does every tick.
    g.evaluate()
    expected = g.p95_latency_ms / 1000.0
    result = g.current_p95_latency_seconds()
    assert abs(result - expected) < 1e-9, (
        f"full-window case must match the pre-6A rolling-percentile "
        f"value exactly (within float tolerance) — expected {expected}, "
        f"got {result}")


def test_no_bootstrap_available():
    g = _fresh_gate()
    # seed_bootstrap() never called -> bootstrap_p95_latency_seconds stays None
    assert g.bootstrap_p95_latency_seconds is None
    g.record_sample(ok=True, latency_ms=1234.0)
    assert g.samples_seen > 0
    result = g.current_p95_latency_seconds()
    assert result == g.ewma_p95_seconds, (
        f"with samples_seen>0 and no bootstrap, must return ewma_p95_seconds "
        f"directly without crashing on the None — got {result}")


TESTS = [
    test_zero_sample_cold_start,
    test_convergence_monotonicity,
    test_sparse_sample_regression_actual_bug,
    test_full_window_fallback_unchanged,
    test_no_bootstrap_available,
]


def main():
    passed = 0
    failed = 0
    for t in TESTS:
        try:
            t()
        except AssertionError as e:
            print(f"FAIL: {t.__name__} — {e}")
            failed += 1
        else:
            print(f"PASS: {t.__name__}")
            passed += 1
    print(f"\n{passed}/{len(TESTS)} passed")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
