"""
tests/test_units_section5b.py
──────────────────────────────
Unit tests for Section 5B (Units Correctness & Lane Derivation):
  - sync_engine.config.target_seconds_per_chunk()
  - sync_engine.gate.rate_to_lanes()
  - sync_engine.throttle_monitor._run_tick()'s corrected, unit-safe
    local_limits_as_lane_counts construction (admission excluded from
    conversion, bandwidth/disk_io routed through rate_to_lanes()).

Standalone script (no pytest dependency), same convention as
tests/test_gate_section2.py and tests/test_calibration_section5a.py:
    python tests/test_units_section5b.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.config import target_seconds_per_chunk, TARGET_CHUNK_LATENCY_MARGIN  # noqa: E402
from sync_engine.gate import (  # noqa: E402
    Gate, rate_to_lanes, RATE_UNIT_MBPS, RATE_UNIT_MB_PER_SEC,
)


# ══════════════════════════════════════════════════════════════════════════
# target_seconds_per_chunk()
# ══════════════════════════════════════════════════════════════════════════

def test_target_seconds_derives_from_threshold_with_margin():
    t = target_seconds_per_chunk(5000.0)
    expected = (5000.0 / 1000.0) * TARGET_CHUNK_LATENCY_MARGIN
    assert abs(t - expected) < 1e-9, f"expected {expected}, got {t}"


def test_target_seconds_scales_with_threshold():
    # A gate with a stricter (lower) latency threshold must get a
    # proportionally shorter target — never a threshold-independent
    # constant (guide 5F caution #107).
    low = target_seconds_per_chunk(1000.0)
    high = target_seconds_per_chunk(10000.0)
    assert high > low, "target seconds must scale with latency_threshold_ms"
    assert abs(high - 10 * low) < 1e-9


def test_target_seconds_non_positive_threshold_returns_zero():
    assert target_seconds_per_chunk(0.0) == 0.0
    assert target_seconds_per_chunk(-5.0) == 0.0
    assert target_seconds_per_chunk(None) == 0.0


# ══════════════════════════════════════════════════════════════════════════
# rate_to_lanes()
# ══════════════════════════════════════════════════════════════════════════

def test_rate_to_lanes_mbps_matches_hand_computed_value():
    # 80 Mbps == 10 MiB/s (80/8). Over a 1-second target with a 10MB
    # (10*1024*1024 byte) chunk, that's exactly 1 lane.
    lanes = rate_to_lanes(80.0, RATE_UNIT_MBPS, target_seconds=1.0,
                           bytes_per_chunk=10 * 1024 * 1024)
    assert abs(lanes - 1.0) < 1e-6, f"expected 1.0 lane, got {lanes}"


def test_rate_to_lanes_mb_per_sec_matches_hand_computed_value():
    # 20 MB/s over a 1-second target with a 10MB chunk == 2 lanes.
    lanes = rate_to_lanes(20.0, RATE_UNIT_MB_PER_SEC, target_seconds=1.0,
                           bytes_per_chunk=10 * 1024 * 1024)
    assert abs(lanes - 2.0) < 1e-6, f"expected 2.0 lanes, got {lanes}"


def test_rate_to_lanes_scales_linearly_with_rate():
    low = rate_to_lanes(10.0, RATE_UNIT_MB_PER_SEC, 1.0, 10 * 1024 * 1024)
    high = rate_to_lanes(40.0, RATE_UNIT_MB_PER_SEC, 1.0, 10 * 1024 * 1024)
    assert abs(high - 4 * low) < 1e-9, "lanes must scale linearly with rate"


def test_rate_to_lanes_inversely_proportional_to_chunk_size():
    small_chunk = rate_to_lanes(20.0, RATE_UNIT_MB_PER_SEC, 1.0, 5 * 1024 * 1024)
    big_chunk = rate_to_lanes(20.0, RATE_UNIT_MB_PER_SEC, 1.0, 20 * 1024 * 1024)
    assert small_chunk > big_chunk, (
        "a smaller chunk size must yield MORE sustainable lanes for the "
        "same achieved rate, not fewer")


def test_rate_to_lanes_rejects_unknown_unit():
    try:
        rate_to_lanes(10.0, "kbps", 1.0, 1024)
        assert False, "expected ValueError for an unrecognized unit"
    except ValueError:
        pass


def test_rate_to_lanes_never_negative_and_handles_bad_inputs_gracefully():
    assert rate_to_lanes(-5.0, RATE_UNIT_MBPS, 1.0, 1024) == 0.0
    assert rate_to_lanes(10.0, RATE_UNIT_MBPS, 0.0, 1024) == 0.0
    assert rate_to_lanes(10.0, RATE_UNIT_MBPS, 1.0, 0) == 0.0
    assert rate_to_lanes(10.0, RATE_UNIT_MBPS, -1.0, 1024) == 0.0


def test_rate_to_lanes_units_are_not_interchangeable():
    # The whole point of 5B: the SAME numeric rate must NOT produce the
    # same lane count under the two different unit tags, because a
    # megaBIT and a megaBYTE are 8x apart. This is a direct regression
    # test for the "6 looked plausible by coincidence" bug (5B.1).
    as_mbps = rate_to_lanes(80.0, RATE_UNIT_MBPS, 1.0, 10 * 1024 * 1024)
    as_mb_per_sec = rate_to_lanes(80.0, RATE_UNIT_MB_PER_SEC, 1.0, 10 * 1024 * 1024)
    assert abs(as_mb_per_sec - 8 * as_mbps) < 1e-6, (
        "80 Mbps and 80 MB/s must differ by exactly the bits/bytes factor "
        "of 8 — if they don't, unit handling has regressed back toward "
        "the original bug")


# ══════════════════════════════════════════════════════════════════════════
# Integration-shaped test: the corrected min() construction
# ══════════════════════════════════════════════════════════════════════════

def test_admission_excluded_bandwidth_disk_io_converted_before_min():
    """Reproduces the shape of throttle_monitor._run_tick()'s corrected
    local_limits_as_lane_counts construction directly (without needing a
    live monitor thread / Firebase / fleet_client), and proves the old bug
    (mixing a raw Mbps number into a min() with a lane count) no longer
    happens: converting first changes which gate is the true bottleneck
    compared to naively min()-ing raw values.
    """
    admission = Gate("admission", floor=4.0, safety_ceiling=32.0,
                      window_size=1, latency_threshold_ms=5000.0)
    bandwidth = Gate("bandwidth", floor=1.0, safety_ceiling=6.52,
                      window_size=1, latency_threshold_ms=5000.0)
    disk_io = Gate("disk_io", floor=1.0, safety_ceiling=50.0,
                   window_size=1, latency_threshold_ms=5000.0)

    # Force each gate to report its ceiling as current_limit (simulates a
    # freshly-calibrated, not-yet-degraded gate) without needing a full
    # windowed evaluate() cycle.
    admission.current_limit = 8.0          # a COUNT: 8 workers
    bandwidth.current_limit = 6.52         # a RATE: 6.52 Mbps (~0.8 MB/s)
    disk_io.current_limit = 45.0           # a RATE: 45 MB/s

    raw_values = {"admission": admission.current_limit,
                  "bandwidth": bandwidth.current_limit,
                  "disk_io": disk_io.current_limit}

    # The OLD (buggy) behavior: naive min() of raw values. bandwidth's
    # 6.52 (a Mbps number) coincidentally looks like a plausible lane
    # count and would incorrectly win the min().
    naive_min = min(raw_values.values())
    assert abs(naive_min - 6.52) < 1e-9, (
        "sanity check on the bug being reproduced: bandwidth's raw Mbps "
        "value should be the smallest raw number here")

    # The NEW (5B-corrected) behavior.
    from sync_engine.config import target_seconds_per_chunk as tspc
    from sync_engine.config import CHUNK_SIZE

    local_limits_as_lane_counts = []
    for name, gate in (("admission", admission), ("bandwidth", bandwidth),
                       ("disk_io", disk_io)):
        if name == "admission":
            local_limits_as_lane_counts.append(gate.current_limit)
            continue
        unit = RATE_UNIT_MBPS if name == "bandwidth" else RATE_UNIT_MB_PER_SEC
        t_sec = tspc(gate.latency_threshold_ms)
        local_limits_as_lane_counts.append(
            rate_to_lanes(gate.current_limit, unit, t_sec, CHUNK_SIZE))

    corrected_min = min(local_limits_as_lane_counts)

    # bandwidth converted to lanes (6.52 Mbps -> ~0.8 MB/s -> a small
    # fraction of a 10MB-chunk lane over a ~3.5s target) must be far
    # smaller than its raw 6.52 number, and must now correctly be the
    # bottleneck (bandwidth really is the slow resource in this scenario).
    assert corrected_min != naive_min, (
        "converting rates to lanes must change the derived limit versus "
        "the old naive min() of mixed units")
    assert corrected_min < admission.current_limit
    assert corrected_min <= disk_io.current_limit


TESTS = [
    test_target_seconds_derives_from_threshold_with_margin,
    test_target_seconds_scales_with_threshold,
    test_target_seconds_non_positive_threshold_returns_zero,
    test_rate_to_lanes_mbps_matches_hand_computed_value,
    test_rate_to_lanes_mb_per_sec_matches_hand_computed_value,
    test_rate_to_lanes_scales_linearly_with_rate,
    test_rate_to_lanes_inversely_proportional_to_chunk_size,
    test_rate_to_lanes_rejects_unknown_unit,
    test_rate_to_lanes_never_negative_and_handles_bad_inputs_gracefully,
    test_rate_to_lanes_units_are_not_interchangeable,
    test_admission_excluded_bandwidth_disk_io_converted_before_min,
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
