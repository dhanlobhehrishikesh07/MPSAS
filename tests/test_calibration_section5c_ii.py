"""
tests/test_calibration_section5c_ii.py
───────────────────────────────────────
Unit tests for Section 5C‑ii (Real Baseline & Rolling Corroboration):
calibration.derive_large_payload_baseline() and config's new
LARGE_PAYLOAD_CALIBRATION_MB / ROLLING_LARGE_BASELINE_WINDOW_SECONDS
constants, plus throttle_monitor._current_baseline_mbps_large()'s
fresh/rolling combination logic and check_mbps_floor()'s new parameter.

derive_large_payload_baseline() and _current_baseline_mbps_large() are
pure/near-pure functions (no real Drive/network calls needed to exercise
the math), so they're tested directly with synthetic data — the same
discipline test_calibration_section5a.py used for derive_floor().
_sample_large_payload_baseline() itself (the real Drive-calling function)
is NOT exercised here for the same reason _sample_bandwidth_baseline()
isn't in the 5A suite — it needs live Drive credentials; that's 5C‑ii's
real-hardware test, not this unit suite.

Standalone script (no pytest dependency) — run with:
    python tests/test_calibration_section5c_ii.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
from pathlib import Path

# Make sync_engine importable when run directly from the project root or
# from within tests/.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.calibration import (  # noqa: E402
    derive_large_payload_baseline,
    derive_floor,
    DEFAULT_GATE_DECREASE_FACTOR,
)
from sync_engine.config import (  # noqa: E402
    CHUNK_SIZE,
    LARGE_PAYLOAD_CALIBRATION_CHUNKS,
    LARGE_PAYLOAD_CALIBRATION_MB,
    ROLLING_LARGE_BASELINE_WINDOW_SECONDS,
)
import sync_engine.throttle_monitor as throttle_monitor  # noqa: E402


# ── config constants — shape checks ─────────────────────────────────────────

def test_large_payload_calibration_mb_tracks_chunk_size():
    # 5C‑ii's own version of 5A.3's "the probe must track CHUNK_SIZE, not a
    # second hardcoded constant" check.
    expected = LARGE_PAYLOAD_CALIBRATION_CHUNKS * (CHUNK_SIZE // (1024 * 1024))
    assert LARGE_PAYLOAD_CALIBRATION_MB == expected, (
        f"LARGE_PAYLOAD_CALIBRATION_MB ({LARGE_PAYLOAD_CALIBRATION_MB}) must be "
        f"derived from CHUNK_SIZE, got mismatch vs expected {expected}"
    )
    # Must be several chunks, not a relabeled single-chunk probe — that was
    # the whole point of not reusing _calibration_blob_mb() here.
    assert LARGE_PAYLOAD_CALIBRATION_MB > (CHUNK_SIZE // (1024 * 1024)), (
        "the large-payload probe must be larger than a single CHUNK_SIZE "
        "chunk, or it isn't shaped like a huge payload"
    )


def test_rolling_window_within_guide_range():
    # Guide 5C‑ii.2 bullet 3: "trailing 30-60 minutes."
    assert 30 * 60 <= ROLLING_LARGE_BASELINE_WINDOW_SECONDS <= 60 * 60, (
        f"ROLLING_LARGE_BASELINE_WINDOW_SECONDS "
        f"({ROLLING_LARGE_BASELINE_WINDOW_SECONDS}) must fall inside the "
        f"guide's stated 30-60 minute range"
    )


# ── derive_large_payload_baseline() — reuses derive_floor(), bottleneck pick ─

def test_derive_large_payload_baseline_picks_bottleneck_direction():
    # Download is the slower (bottleneck) direction here — the derived
    # baseline must be based on download's samples/median, not upload's.
    import statistics
    upload_samples = [20.0, 21.0, 19.0]
    download_samples = [5.0, 5.5, 4.5]
    result = derive_large_payload_baseline(upload_samples, download_samples)
    expected = derive_floor(download_samples, statistics.median(download_samples),
                             DEFAULT_GATE_DECREASE_FACTOR)
    assert result == expected, (
        f"expected the bottleneck (download) direction's derive_floor result "
        f"{expected}, got {result}"
    )
    assert result < min(upload_samples), (
        "baseline derived from the slow direction must not exceed the fast "
        "direction's samples"
    )


def test_derive_large_payload_baseline_symmetric_when_upload_is_bottleneck():
    upload_samples = [3.0, 3.2, 2.8]
    download_samples = [40.0, 41.0, 39.0]
    result = derive_large_payload_baseline(upload_samples, download_samples)
    import statistics
    expected = derive_floor(upload_samples, statistics.median(upload_samples),
                             DEFAULT_GATE_DECREASE_FACTOR)
    assert result == expected


def test_derive_large_payload_baseline_none_when_no_samples():
    assert derive_large_payload_baseline([], []) is None, (
        "no samples in either direction must yield None, never 0.0 — a "
        "0.0 baseline would trip the safety net on every tick"
    )


def test_derive_large_payload_baseline_handles_one_sided_data():
    # Upload trials all failed but download succeeded — must not crash,
    # must use the direction that actually has data.
    result = derive_large_payload_baseline([], [10.0, 9.5, 10.5])
    assert result is not None
    assert result > 0.0


# ── throttle_monitor._current_baseline_mbps_large() — conservative combine ──

def test_current_baseline_falls_back_to_whichever_source_exists():
    import sync_engine.throttle_monitor as tm

    orig_getter = tm.get_local_baseline_mbps_large
    orig_stats = tm._rolling_window_stats
    try:
        tm.get_local_baseline_mbps_large = lambda: None
        tm._rolling_window_stats = lambda window_seconds: (0.0, 0.0, 6.0)
        assert tm._current_baseline_mbps_large() == 6.0, (
            "with no fresh calibration reading, the rolling baseline alone "
            "must be used"
        )

        tm.get_local_baseline_mbps_large = lambda: 4.0
        tm._rolling_window_stats = lambda window_seconds: (0.0, 0.0, 0.0)
        assert tm._current_baseline_mbps_large() == 4.0, (
            "a rolling reading of exactly 0.0 means 'no traffic in the "
            "window yet', not a real 0 MB/s sample — fresh calibration "
            "alone must be used"
        )

        tm.get_local_baseline_mbps_large = lambda: None
        tm._rolling_window_stats = lambda window_seconds: (0.0, 0.0, 0.0)
        assert tm._current_baseline_mbps_large() is None, (
            "with neither source available, the result must be None, "
            "never 0.0"
        )
    finally:
        tm.get_local_baseline_mbps_large = orig_getter
        tm._rolling_window_stats = orig_stats


# ── check_mbps_floor() — new parameter, same fail-quiet default behavior ────

def test_check_mbps_floor_no_op_when_baseline_none():
    triggered, counter = throttle_monitor.check_mbps_floor(1.0, 0, baseline_mbps_large=None)
    assert triggered is False
    assert counter == 0


def test_check_mbps_floor_triggers_on_sustained_breach():
    baseline = 10.0
    counter = 0
    triggered = False
    for _ in range(throttle_monitor.SUSTAINED_BREACH_TICKS):
        triggered, counter = throttle_monitor.check_mbps_floor(5.0, counter, baseline)
    assert triggered is True, "must trigger after SUSTAINED_BREACH_TICKS consecutive breaches"


def test_check_mbps_floor_resets_on_healthy_tick():
    baseline = 10.0
    _, counter = throttle_monitor.check_mbps_floor(5.0, 0, baseline)
    _, counter = throttle_monitor.check_mbps_floor(5.0, counter, baseline)
    assert counter == 2
    triggered, counter = throttle_monitor.check_mbps_floor(20.0, counter, baseline)
    assert triggered is False
    assert counter == 0, "a healthy reading above baseline must reset the breach counter"


TESTS = [
    test_large_payload_calibration_mb_tracks_chunk_size,
    test_rolling_window_within_guide_range,
    test_derive_large_payload_baseline_picks_bottleneck_direction,
    test_derive_large_payload_baseline_symmetric_when_upload_is_bottleneck,
    test_derive_large_payload_baseline_none_when_no_samples,
    test_derive_large_payload_baseline_handles_one_sided_data,
    test_current_baseline_falls_back_to_whichever_source_exists,
    test_check_mbps_floor_no_op_when_baseline_none,
    test_check_mbps_floor_triggers_on_sustained_breach,
    test_check_mbps_floor_resets_on_healthy_tick,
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
