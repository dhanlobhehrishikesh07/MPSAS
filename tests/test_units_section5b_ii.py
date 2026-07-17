"""
tests/test_units_section5b_ii.py
───────────────────────────────────
Unit tests for Section 5B‑ii (Dynamic BDP-Based Lane Derivation —
regression fix for 5B):
  - sync_engine.gate.rate_to_bytes_per_sec()
  - sync_engine.gate.bdp_lanes()
  - sync_engine.gate.Gate.current_p95_latency_seconds() / seed_bootstrap()
  - sync_engine.throttle_monitor._run_tick()'s corrected, unit-safe
    local_limits_as_lane_counts construction (admission excluded from
    conversion, bandwidth/disk_io routed through bdp_lanes()).

Renamed from tests/test_units_section5b.py (v25.5B) — gate.rate_to_lanes()
and config.target_seconds_per_chunk() are REMOVED as of this section, not
retuned; see MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx
for the full root-cause writeup this file is testing against.

Standalone script (no pytest dependency), same convention as
tests/test_gate_section2.py and tests/test_calibration_section5a.py:
    python tests/test_units_section5b_ii.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import (  # noqa: E402
    Gate, bdp_lanes, rate_to_bytes_per_sec, RATE_UNIT_MBPS, RATE_UNIT_MB_PER_SEC,
)
from sync_engine.config import CHUNK_SIZE  # noqa: E402


# ══════════════════════════════════════════════════════════════════════════
# rate_to_bytes_per_sec() — unit conversion only
# ══════════════════════════════════════════════════════════════════════════

def test_rate_to_bytes_per_sec_mbps():
    bps = rate_to_bytes_per_sec(80.0, RATE_UNIT_MBPS)
    expected = 10 * 1024 * 1024
    assert abs(bps - expected) < 1.0, f"expected {expected}, got {bps}"


def test_rate_to_bytes_per_sec_mb_per_sec():
    bps = rate_to_bytes_per_sec(20.0, RATE_UNIT_MB_PER_SEC)
    expected = 20 * 1024 * 1024
    assert abs(bps - expected) < 1.0, f"expected {expected}, got {bps}"


def test_rate_to_bytes_per_sec_units_are_not_interchangeable():
    as_mbps = rate_to_bytes_per_sec(80.0, RATE_UNIT_MBPS)
    as_mb_per_sec = rate_to_bytes_per_sec(80.0, RATE_UNIT_MB_PER_SEC)
    assert abs(as_mb_per_sec - 8 * as_mbps) < 1e-3, (
        "80 Mbps and 80 MB/s must differ by exactly the bits/bytes factor of 8")


def test_rate_to_bytes_per_sec_rejects_unknown_unit():
    try:
        rate_to_bytes_per_sec(10.0, "kbps")
        assert False, "expected ValueError for an unrecognized unit"
    except ValueError:
        pass


def test_rate_to_bytes_per_sec_never_negative():
    assert rate_to_bytes_per_sec(-5.0, RATE_UNIT_MBPS) == 0.0


# ══════════════════════════════════════════════════════════════════════════
# bdp_lanes() — THE root-cause fix
# ══════════════════════════════════════════════════════════════════════════

def test_bdp_lanes_matches_hand_computed_value():
    lanes = bdp_lanes(throughput_bytes_per_sec=10 * 1024 * 1024,
                       p95_latency_seconds=1.0,
                       bytes_per_chunk=10 * 1024 * 1024)
    assert abs(lanes - 1.0) < 1e-6, f"expected 1.0 lane, got {lanes}"


def test_bdp_lanes_scales_linearly_with_throughput():
    low = bdp_lanes(10 * 1024 * 1024, 1.0, 10 * 1024 * 1024)
    high = bdp_lanes(40 * 1024 * 1024, 1.0, 10 * 1024 * 1024)
    assert abs(high - 4 * low) < 1e-6


def test_bdp_lanes_scales_linearly_with_completion_time():
    fast = bdp_lanes(10 * 1024 * 1024, 1.0, 10 * 1024 * 1024)
    slow = bdp_lanes(10 * 1024 * 1024, 4.0, 10 * 1024 * 1024)
    assert abs(slow - 4 * fast) < 1e-6


def test_bdp_lanes_inversely_proportional_to_chunk_size():
    small_chunk = bdp_lanes(20 * 1024 * 1024, 1.0, 5 * 1024 * 1024)
    big_chunk = bdp_lanes(20 * 1024 * 1024, 1.0, 20 * 1024 * 1024)
    assert small_chunk > big_chunk


def test_bdp_lanes_never_negative_and_handles_bad_inputs_gracefully():
    assert bdp_lanes(-5.0, 1.0, 1024) == 0.0
    assert bdp_lanes(10.0, 0.0, 1024) == 0.0
    assert bdp_lanes(10.0, -1.0, 1024) == 0.0
    assert bdp_lanes(10.0, 1.0, 0) == 0.0
    assert bdp_lanes(None, 1.0, 1024) == 0.0
    assert bdp_lanes(10.0, None, 1024) == 0.0


def test_bdp_lanes_low_bandwidth_no_longer_floors_at_one_lane():
    low_bw_bytes_per_sec = rate_to_bytes_per_sec(5.0, RATE_UNIT_MBPS)
    observed_p95_seconds = CHUNK_SIZE / low_bw_bytes_per_sec
    lanes = bdp_lanes(low_bw_bytes_per_sec, observed_p95_seconds, CHUNK_SIZE)
    assert lanes > 0.0
    assert abs(lanes - 1.0) < 1e-6


# ══════════════════════════════════════════════════════════════════════════
# Gate.current_p95_latency_seconds() / seed_bootstrap() — 5B‑ii.2.4
# ══════════════════════════════════════════════════════════════════════════

def test_gate_p95_seconds_none_before_any_reading():
    g = Gate("bandwidth", floor=1.0, safety_ceiling=10.0, window_size=5)
    assert g.current_p95_latency_seconds() is None


def test_gate_bootstrap_seed_used_before_window_fills():
    g = Gate("bandwidth", floor=1.0, safety_ceiling=10.0, window_size=5)
    g.seed_bootstrap(p95_latency_seconds=2.5)
    assert abs(g.current_p95_latency_seconds() - 2.5) < 1e-9


def test_gate_bootstrap_ignored_for_non_positive_value():
    g = Gate("bandwidth", floor=1.0, safety_ceiling=10.0, window_size=5)
    g.seed_bootstrap(p95_latency_seconds=0.0)
    assert g.current_p95_latency_seconds() is None
    g.seed_bootstrap(p95_latency_seconds=None)
    assert g.current_p95_latency_seconds() is None


def test_gate_live_p95_overrides_bootstrap_once_window_fills():
    g = Gate("bandwidth", floor=1.0, safety_ceiling=10.0, window_size=3,
              latency_threshold_ms=5000.0)
    g.seed_bootstrap(p95_latency_seconds=9.0)
    assert abs(g.current_p95_latency_seconds() - 9.0) < 1e-9
    for _ in range(3):
        g.record_sample(ok=True, latency_ms=200.0)
    g.evaluate()
    live_seconds = g.current_p95_latency_seconds()
    assert abs(live_seconds - 0.2) < 1e-6, (
        f"expected live rolling p95 (0.2s) to override the 9.0s bootstrap "
        f"seed once the window is full, got {live_seconds}")


# ══════════════════════════════════════════════════════════════════════════
# Integration-shaped test: the corrected min() construction
# ══════════════════════════════════════════════════════════════════════════

def test_admission_excluded_bandwidth_disk_io_converted_before_min():
    admission = Gate("admission", floor=4.0, safety_ceiling=32.0,
                      window_size=1, latency_threshold_ms=5000.0)
    bandwidth = Gate("bandwidth", floor=1.0, safety_ceiling=6.52,
                      window_size=1, latency_threshold_ms=5000.0)
    disk_io = Gate("disk_io", floor=1.0, safety_ceiling=50.0,
                   window_size=1, latency_threshold_ms=5000.0)

    admission.current_limit = 8.0
    bandwidth.current_limit = 6.52
    disk_io.current_limit = 45.0
    bandwidth.seed_bootstrap(p95_latency_seconds=3.5)
    disk_io.seed_bootstrap(p95_latency_seconds=3.5)

    raw_values = {"admission": admission.current_limit,
                  "bandwidth": bandwidth.current_limit,
                  "disk_io": disk_io.current_limit}

    naive_min = min(raw_values.values())
    assert abs(naive_min - 6.52) < 1e-9

    local_limits_as_lane_counts = []
    for name, gate in (("admission", admission), ("bandwidth", bandwidth),
                       ("disk_io", disk_io)):
        if name == "admission":
            local_limits_as_lane_counts.append(gate.current_limit)
            continue
        unit = RATE_UNIT_MBPS if name == "bandwidth" else RATE_UNIT_MB_PER_SEC
        throughput_bytes_per_sec = rate_to_bytes_per_sec(gate.current_limit, unit)
        p95_seconds = gate.current_p95_latency_seconds()
        local_limits_as_lane_counts.append(
            bdp_lanes(throughput_bytes_per_sec, p95_seconds, CHUNK_SIZE))

    corrected_min = min(local_limits_as_lane_counts)

    assert corrected_min != naive_min
    assert corrected_min < admission.current_limit
    assert corrected_min <= disk_io.current_limit


TESTS = [
    test_rate_to_bytes_per_sec_mbps,
    test_rate_to_bytes_per_sec_mb_per_sec,
    test_rate_to_bytes_per_sec_units_are_not_interchangeable,
    test_rate_to_bytes_per_sec_rejects_unknown_unit,
    test_rate_to_bytes_per_sec_never_negative,
    test_bdp_lanes_matches_hand_computed_value,
    test_bdp_lanes_scales_linearly_with_throughput,
    test_bdp_lanes_scales_linearly_with_completion_time,
    test_bdp_lanes_inversely_proportional_to_chunk_size,
    test_bdp_lanes_never_negative_and_handles_bad_inputs_gracefully,
    test_bdp_lanes_low_bandwidth_no_longer_floors_at_one_lane,
    test_gate_p95_seconds_none_before_any_reading,
    test_gate_bootstrap_seed_used_before_window_fills,
    test_gate_bootstrap_ignored_for_non_positive_value,
    test_gate_live_p95_overrides_bootstrap_once_window_fills,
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
