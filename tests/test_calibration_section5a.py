"""
tests/test_calibration_section5a.py
────────────────────────────────────
Unit tests for sync_engine.calibration's Section 5A root-cause fix:
derive_floor(), _confidence_met(), and _calibration_blob_mb(). These are
pure functions (no Drive/network calls), so they're tested directly with
synthetic data — the same "unit test the math in isolation" discipline
Section 2's test_gate_section2.py used for Gate.evaluate().

_sample_disk_baseline() is local-disk-only (no Drive dependency), so it is
also exercised for real here to confirm the multi-trial protocol actually
returns a median + a real sample list.

Standalone script (no pytest dependency) — run with:
    python tests/test_calibration_section5a.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
from pathlib import Path

# Make sync_engine importable when run directly from the project root or
# from within tests/.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.calibration import (  # noqa: E402
    derive_floor,
    _confidence_met,
    _calibration_blob_mb,
    _sample_disk_baseline,
    DEFAULT_GATE_DECREASE_FACTOR,
    MIN_CALIBRATION_TRIALS,
    MAX_CALIBRATION_TRIALS,
)
from sync_engine.config import CHUNK_SIZE  # noqa: E402


# ── derive_floor() — the core 5A.2 fix ──────────────────────────────────────

def test_derive_floor_never_equals_ceiling_for_low_variance_samples():
    # The exact shape of the original bug: a device where every trial came
    # back nearly identical (e.g. 34 identical-value DECREASE warnings from
    # the audit). Even here, derive_floor must not return the ceiling.
    samples = [10.0, 10.0, 10.0]
    ceiling = 10.0
    floor = derive_floor(samples, ceiling, gate_decrease_factor=0.5)
    assert floor < ceiling, f"floor ({floor}) must be strictly below ceiling ({ceiling})"
    assert floor == 5.0, f"expected invariant clamp to ceiling*0.5=5.0, got {floor}"


def test_derive_floor_uses_observed_variance_when_conservative_enough():
    # Real variance (min=6.0) is already below the invariant ceiling
    # (10.0*0.5=5.0)? No — 6.0 > 5.0, so it must clamp DOWN to 5.0.
    samples = [10.0, 9.0, 6.0]
    floor = derive_floor(samples, ceiling=10.0, gate_decrease_factor=0.5)
    assert floor == 5.0, f"expected clamp to invariant 5.0, got {floor}"

    # Now give it real variance that's already conservative enough
    # (min=3.0 < invariant 5.0) — derive_floor should use the OBSERVED
    # variance, not manufacture an even-lower number.
    samples2 = [10.0, 9.0, 3.0]
    floor2 = derive_floor(samples2, ceiling=10.0, gate_decrease_factor=0.5)
    assert floor2 == 3.0, f"expected observed_min=3.0 to be used directly, got {floor2}"


def test_derive_floor_never_negative():
    floor = derive_floor([], ceiling=0.0, gate_decrease_factor=0.5)
    assert floor == 0.0
    floor2 = derive_floor([-5.0], ceiling=10.0, gate_decrease_factor=0.5)
    assert floor2 >= 0.0, f"floor must never go negative, got {floor2}"


def test_derive_floor_empty_samples_falls_back_to_invariant_only():
    floor = derive_floor([], ceiling=8.0, gate_decrease_factor=0.5)
    assert floor == 4.0, f"expected 8.0*0.5=4.0 with no samples, got {floor}"


def test_derive_floor_respects_gate_specific_decrease_factor():
    # A gate with a stricter (smaller) decrease_factor must get a
    # correspondingly lower invariant ceiling — the whole point of taking
    # gate_decrease_factor as an explicit argument instead of a hardcoded
    # fraction shared across every gate.
    samples = [10.0, 10.0, 10.0]
    floor_default = derive_floor(samples, 10.0, gate_decrease_factor=0.5)
    floor_strict = derive_floor(samples, 10.0, gate_decrease_factor=0.2)
    assert floor_strict < floor_default, (
        f"a stricter decrease_factor must produce a lower floor "
        f"({floor_strict} should be < {floor_default})"
    )
    assert floor_strict == 2.0


def test_derive_floor_matches_gate_default_decrease_factor_constant():
    # DEFAULT_GATE_DECREASE_FACTOR must match gate.Gate.__init__'s own
    # default (0.5) — calibration.py constructs Gate objects without
    # overriding decrease_factor, so a drift here would silently floor
    # every gate using the wrong invariant.
    from sync_engine.gate import Gate
    import inspect
    default = inspect.signature(Gate.__init__).parameters["decrease_factor"].default
    assert DEFAULT_GATE_DECREASE_FACTOR == default, (
        f"calibration.DEFAULT_GATE_DECREASE_FACTOR ({DEFAULT_GATE_DECREASE_FACTOR}) "
        f"has drifted from Gate.__init__'s own default ({default})"
    )


# ── The structural invariant itself, generalized (5A.2's stated goal) ──────

def test_gate_can_actually_decrease_below_its_starting_point():
    # This is the actual regression the whole section exists to close:
    # construct a Gate the way calibration.py now would, then prove a
    # DECREASE can move current_limit below floor's old (buggy) value.
    from sync_engine.gate import Gate

    ceiling = 10.0
    samples = [10.0, 10.0, 10.0]  # a "boring", low-variance device
    floor = derive_floor(samples, ceiling, DEFAULT_GATE_DECREASE_FACTOR)
    gate = Gate("bandwidth", floor=floor, safety_ceiling=ceiling,
                window_size=2, decrease_factor=0.5, cooldown_ticks=0)
    gate.current_limit = ceiling  # simulate having climbed to the ceiling
    gate.record_sample(ok=False, latency_ms=1.0)
    gate.record_sample(ok=False, latency_ms=1.0)
    new_limit = gate.evaluate()
    assert new_limit < ceiling, (
        f"DECREASE must actually lower current_limit below the ceiling it "
        f"started at; got {new_limit} (this is the exact v25.4E bug if it fails)"
    )


# ── _confidence_met() ────────────────────────────────────────────────────

def test_confidence_not_met_with_fewer_than_two_samples():
    assert _confidence_met([], 0.15) is False
    assert _confidence_met([5.0], 0.15) is False


def test_confidence_met_for_stable_samples():
    assert _confidence_met([10.0, 10.1, 9.9], 0.15) is True


def test_confidence_not_met_for_noisy_samples():
    assert _confidence_met([1.0, 10.0, 20.0], 0.15) is False


# ── _calibration_blob_mb() (5A.3) ───────────────────────────────────────────

def test_calibration_blob_tracks_chunk_size():
    expected = max(1, CHUNK_SIZE // (1024 * 1024))
    assert _calibration_blob_mb() == expected
    # Sanity: this must no longer be the old fixed 2MB unless CHUNK_SIZE
    # itself happens to be 2MB (it's 10MB per config.py as of this
    # release) — the whole point of 5A.3 is that it tracks CHUNK_SIZE.
    assert _calibration_blob_mb() == CHUNK_SIZE // (1024 * 1024)


# ── _sample_disk_baseline() — real local-disk multi-trial run (5A.1) ───────

def test_disk_baseline_runs_multiple_trials_and_returns_real_samples():
    # Small test_mb to keep this fast; still exercises the real multi-trial
    # loop end-to-end (no mocking) since it's local-disk-only.
    write_median, write_samples, read_median = _sample_disk_baseline(test_mb=2)
    assert len(write_samples) >= MIN_CALIBRATION_TRIALS or len(write_samples) == 0, (
        "disk baseline must either run at least MIN_CALIBRATION_TRIALS or "
        "have every trial fail"
    )
    assert len(write_samples) <= MAX_CALIBRATION_TRIALS
    if write_samples:
        assert write_median > 0.0
        # This is the actual 5A.1 fix made visible: there is now a real
        # list of >=1 samples to derive variance from, not a single value
        # silently promoted to both floor and ceiling.
        floor = derive_floor(write_samples, write_median, DEFAULT_GATE_DECREASE_FACTOR)
        assert floor <= write_median


TESTS = [
    test_derive_floor_never_equals_ceiling_for_low_variance_samples,
    test_derive_floor_uses_observed_variance_when_conservative_enough,
    test_derive_floor_never_negative,
    test_derive_floor_empty_samples_falls_back_to_invariant_only,
    test_derive_floor_respects_gate_specific_decrease_factor,
    test_derive_floor_matches_gate_default_decrease_factor_constant,
    test_gate_can_actually_decrease_below_its_starting_point,
    test_confidence_not_met_with_fewer_than_two_samples,
    test_confidence_met_for_stable_samples,
    test_confidence_not_met_for_noisy_samples,
    test_calibration_blob_tracks_chunk_size,
    test_disk_baseline_runs_multiple_trials_and_returns_real_samples,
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
