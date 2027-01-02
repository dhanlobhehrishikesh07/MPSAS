"""A5 part 38: checks from the full read of throttle_monitor.py and calibration.py. No Drive or Firebase.
Usage (repository root): python audit/evidence/A5zm_checks.py"""
import sys, os
sys.path.insert(0, os.getcwd())
from sync_engine import throttle_monitor as tm, calibration as cal, drive_client as dc, config
from sync_engine.gate import Gate

print("1. idle device: throughput check with no completed files")
n = 0
for tick in range(1, 13):
    fph, avg, _ = tm._rolling_window_stats(30)
    hit, n = tm.check_throughput_floor(fph, n)
    print(f"   tick {tick}: fph={fph:.0f} baseline={tm._select_active_baseline(avg)} breach={hit}")

print("2. large-file baseline when every download fails")
dc.get_drive_service = lambda: object()
dc.drive_upload_chunk = lambda s, b, name: "id"
dc.drive_download_chunk = lambda s, i: None
dc.drive_delete_file = lambda s, i: None
up, down = cal._sample_large_payload_baseline(blob_mb=1)
print(f"   uploads={len(up)} downloads={len(down)} baseline_is_none={cal.derive_large_payload_baseline(up, down) is None}")

print("3. probe samples in the bandwidth gate (6 s calibration seed, real chunks 6 s, probes 0.5 s)")
g = Gate("bandwidth", floor=1.0, safety_ceiling=10.0, ewma_alpha=config.EWMA_ALPHA_P95)
g.seed_bootstrap(p95_latency_seconds=6.0)
for i in range(1, 11):
    g.record_sample(True, 500.0)
    if i in (1, 5, 10):
        print(f"   after {i} probe(s): p95 used for lanes = {g.current_p95_latency_seconds():.2f} s")

print("4. share ceilings (same formula as _run_tick section 2b)")
for c in (1.0, 1.9, 2.0, 8.0):
    large = max(1, int(c * config.LARGE_PAYLOAD_POOL_RESERVE_PCT)); small = max(1, int(c) - large)
    print(f"   admission_ceiling={c}: small {small} + large {large} = {small + large}")
