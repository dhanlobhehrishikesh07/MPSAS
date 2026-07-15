#!/usr/bin/env python3
"""
testbench/run_bench.py
────────────────────────
One-click local test bench for MPSAS's Dynamic Multi-Gate Throttling
(Section 4). Generates real synthetic workload data per test and drives
the REAL code (sync_engine.gate / state / throttle_monitor / fleet_client)
end to end — not the hand-built Gate objects in isolation that
tests/test_throttle_monitor_section4b.py's simulation uses, and not fake
numbers. Fleet tests (6/7/8) spawn genuinely separate OS processes
coordinating through a shared fake-Firebase file (testbench/
fake_fleet_backend.py), so real process concurrency/timing is exercised.

    python testbench/run_bench.py                       # all 8, ~3-5 min
    python testbench/run_bench.py --tests 1,2,4,5        # single-device only
    python testbench/run_bench.py --tests 6,7,8          # fleet only
    python testbench/run_bench.py --hardware "my-laptop" --full
        (--full uses guide-length durations: >=5 min per single-device
        test, matching MPSAS_Real_Hardware_Test_Guide.md's own bar)

Results are appended to logs/section4b_test_results.jsonl, tagged
"bench": "testbench-v1" and "hardware": <what you passed>, so they're
distinguishable from both the pure-logic simulation entries and any
genuinely real-hardware entries you add later.

════════════════════════════════════════════════════════════════════════
READ THIS BEFORE TREATING A BENCH "8/8 PASS" AS THE REAL-HARDWARE SIGN-OFF
════════════════════════════════════════════════════════════════════════
This bench is genuinely more real than the existing simulation test: it
writes/reads real files, burns real CPU, and (for 6/7/8) coordinates
real separate OS processes over real elapsed wall-clock time. That makes
it a good tool for iterating on AIMD constants (floors, ceilings, step
percentages, window sizes) quickly and safely on your own machine.

It is still running on ONE physical machine, against a FAKE Firebase
backend, with NO real network latency/jitter. Per CAUTION_REFERENCE.md
rule #11 and MPSAS_Real_Hardware_Test_Guide.md, it does NOT satisfy the
requirement for genuinely separate reference/low-spec/high-spec hardware,
a real Firebase project, or real cross-region network variance. Do not
move rule #11 from OUTSTANDING to CLEARED off the back of this bench
alone — use it to get confident locally, then run the real-hardware guide
for sign-off.
"""
import argparse
import json
import multiprocessing
import shutil
import sys
import tempfile
import time
from pathlib import Path

PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
sys.path.insert(0, PROJECT_ROOT)

from testbench import workload                              # noqa: E402
from testbench.fake_fleet_backend import install, FileBackend  # noqa: E402
from testbench import workers                                # noqa: E402

RESULTS_LOG = Path(PROJECT_ROOT) / "logs" / "section4b_test_results.jsonl"
RESULTS_LOG.parent.mkdir(parents=True, exist_ok=True)

_PASS, _FAIL = [], []


def _record(name, passed, metrics, hardware):
    entry = {
        "test": name, "passed": passed, "timestamp": time.time(),
        "metrics": metrics, "hardware": hardware,
        "bench": "testbench-v1", "synthetic_data": True,
        "note": "generated locally by testbench/run_bench.py — real code path, "
                "real disk/CPU/process timing, FAKE Firebase backend, single "
                "physical machine. Does not by itself clear "
                "CAUTION_REFERENCE.md rule #11 — see MPSAS_Real_Hardware_Test_Guide.md.",
    }
    with open(RESULTS_LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")
    (_PASS if passed else _FAIL).append(name)
    print(f"{'PASS' if passed else 'FAIL'} — {name} — "
          f"{ {k: v for k, v in metrics.items() if k != 'note'} }")


def _fresh_monitor(store_path, device_name, project, tick_interval):
    """Installs the fake backend, resets throttle_monitor's in-process
    state, and starts a fresh monitor thread. Import is local so each
    single-device test gets a clean sync_engine module state.
    """
    import importlib
    import sync_engine as core
    import sync_engine.throttle_monitor as tm
    import sync_engine.state as state
    install(store_path, device_name)
    # Reset per-run state so consecutive bench tests don't inherit a prior
    # test's calibrated gates / completion history / gate4 limit.
    state.LOCAL_GATES.clear()
    state._file_completions.clear()
    state._bytes_completions.clear()
    tm._set_gate4_limit(core.DYNAMIC_MAX_LANES)
    core.start_monitor(project, tick_interval=tick_interval)
    return core


# ══════════════════════════════════════════════════════════════════════════
# Tests 1-5: single-device, real files, real CPU
# ══════════════════════════════════════════════════════════════════════════
def test_1_small_file_burst(args, workdir):
    core = _fresh_monitor(workdir / "fleet.json", "bench-reference", args.project, args.tick_interval)
    data_dir = workdir / "t1_files"
    t_end = time.monotonic() + args.duration
    total_files = 0
    try:
        while time.monotonic() < t_end:
            batch = workload.make_small_files(data_dir, count=50, min_kb=1, max_kb=40)
            for p, size in batch:
                w_ms, r_ms, ok = workload.timed_chunk_write_read(p, p.read_bytes())
                core.report_chunk_result("disk_io", ok, w_ms or 999.0)
                core.report_chunk_result("bandwidth", ok, r_ms or 999.0)
                core.record_file_completed(chunk_count=1, byte_count=size)
                total_files += 1
        recent_files, _recent_bytes = core.get_recent_completions(args.duration)
        fph_rate = len(recent_files) * (3600.0 / args.duration)
        passed = fph_rate >= args.small_burst_floor
        metrics = {"files_completed": total_files, "measured_files_per_hour": round(fph_rate, 0),
                   "pass_floor": args.small_burst_floor, "gate4_limit": core.get_gate4_limit()}
    finally:
        core.stop_monitor()
        workload.cleanup(data_dir)
    _record("1_small_file_burst", passed, metrics, args.hardware)


def test_2_huge_single_payload(args, workdir):
    core = _fresh_monitor(workdir / "fleet.json", "bench-reference", args.project, args.tick_interval)
    huge_path = workdir / "t2_huge.bin"
    try:
        t0 = time.monotonic()
        _, size_written = workload.make_huge_file(huge_path, size_mb=args.huge_mb, chunk_mb=10)
        with open(huge_path, "rb") as f:
            chunk = f.read(10 * 1024 * 1024)   # one real 10MB chunk, reused for the timing loop
        chunks_done, bytes_done = 0, 0
        t_end = time.monotonic() + args.duration
        while time.monotonic() < t_end:
            w_ms, r_ms, ok = workload.timed_chunk_write_read(workdir / "t2_chunk.tmp", chunk)
            core.report_chunk_result("bandwidth", ok, w_ms or 999.0)
            chunks_done += 1
            bytes_done += len(chunk)
        elapsed = time.monotonic() - t0
        core.record_file_completed(chunk_count=chunks_done, byte_count=bytes_done)
        mbps = (bytes_done / (1024.0 * 1024.0)) / max(elapsed, 0.001)
        passed = mbps > 0 and core.get_gate4_limit() >= 1
        metrics = {"sustained_mbps": round(mbps, 2), "chunks_done": chunks_done,
                   "candidate_BASELINE_MBPS_LARGE": round(mbps * 0.8, 2),
                   "gate4_limit": core.get_gate4_limit()}
    finally:
        core.stop_monitor()
        workload.cleanup(workdir / "t2_huge.bin", workdir / "t2_chunk.tmp")
    _record("2_huge_single_payload", passed, metrics, args.hardware)


def test_3_mixed_workload(args, workdir):
    import threading
    core = _fresh_monitor(workdir / "fleet.json", "bench-reference", args.project, args.tick_interval)
    stop = threading.Event()
    small_dir, huge_path = workdir / "t3_small", workdir / "t3_huge.bin"
    counters = {"small_files": 0, "huge_chunks": 0}

    def burst_loop():
        while not stop.is_set():
            for p, size in workload.make_small_files(small_dir, count=20, min_kb=1, max_kb=30):
                w_ms, r_ms, ok = workload.timed_chunk_write_read(p, p.read_bytes())
                core.report_chunk_result("disk_io", ok, w_ms or 999.0)
                core.record_file_completed(chunk_count=1, byte_count=size)
                counters["small_files"] += 1

    def huge_loop():
        chunk = b"\0" * (5 * 1024 * 1024)
        while not stop.is_set():
            w_ms, r_ms, ok = workload.timed_chunk_write_read(huge_path, chunk)
            core.report_chunk_result("bandwidth", ok, w_ms or 999.0)
            counters["huge_chunks"] += 1

    try:
        t_burst, t_huge = threading.Thread(target=burst_loop), threading.Thread(target=huge_loop)
        t_burst.start(); t_huge.start()
        time.sleep(args.duration)
        stop.set()
        t_burst.join(timeout=5); t_huge.join(timeout=5)
        disk_limit = core.LOCAL_GATES["disk_io"].current_limit
        disk_floor = core.LOCAL_GATES["disk_io"].floor
        bw_limit = core.LOCAL_GATES["bandwidth"].current_limit
        bw_floor = core.LOCAL_GATES["bandwidth"].floor
        passed = (counters["small_files"] > 0 and counters["huge_chunks"] > 0
                  and disk_limit > disk_floor * 0.99 and bw_limit > bw_floor * 0.99)
        metrics = {**counters, "disk_io_limit": round(disk_limit, 2), "disk_io_floor": disk_floor,
                   "bandwidth_limit": round(bw_limit, 2), "bandwidth_floor": bw_floor}
    finally:
        core.stop_monitor()
        workload.cleanup(small_dir, huge_path)
    _record("3_mixed_workload", passed, metrics, args.hardware)


def test_4_low_spec_device(args, workdir):
    extra_threads = max(2, multiprocessing.cpu_count())
    core = _fresh_monitor(workdir / "fleet.json", "bench-lowspec", args.project, args.tick_interval)
    data_dir = workdir / "t4_files"
    gate4_samples = []
    total_files = 0
    try:
        with workload.CpuLoadInjector(extra_threads=extra_threads):
            t_end = time.monotonic() + args.duration
            while time.monotonic() < t_end:
                for p, size in workload.make_small_files(data_dir, count=10, min_kb=1, max_kb=20):
                    w_ms, r_ms, ok = workload.timed_chunk_write_read(p, p.read_bytes())
                    core.report_chunk_result("disk_io", ok, w_ms or 999.0)
                    core.record_file_completed(chunk_count=1, byte_count=size)
                    total_files += 1
                gate4_samples.append(core.get_gate4_limit())
        never_zero = all(v >= 1 for v in gate4_samples) if gate4_samples else False
        passed = never_zero and total_files > 0
        metrics = {"cpu_load_threads": extra_threads, "files_completed": total_files,
                   "min_gate4_observed": min(gate4_samples) if gate4_samples else None,
                   "never_collapsed_to_zero": never_zero}
    finally:
        core.stop_monitor()
        workload.cleanup(data_dir)
    _record("4_low_spec_device", passed, metrics, args.hardware)


def test_5_high_spec_device(args, workdir):
    core = _fresh_monitor(workdir / "fleet.json", "bench-highspec", args.project, args.tick_interval)
    data_dir = workdir / "t5_files"
    try:
        start_limit = core.LOCAL_GATES["bandwidth"].current_limit
        start_ceiling = core.LOCAL_GATES["bandwidth"].safety_ceiling
        t_end = time.monotonic() + args.duration
        while time.monotonic() < t_end:
            for p, size in workload.make_small_files(data_dir, count=20, min_kb=1, max_kb=20):
                w_ms, r_ms, ok = workload.timed_chunk_write_read(p, p.read_bytes())
                core.report_chunk_result("bandwidth", ok, min(w_ms or 1.0, 2.0))  # fast, clean signal
                core.record_file_completed(chunk_count=1, byte_count=size)
        end_limit = core.LOCAL_GATES["bandwidth"].current_limit
        climbed = end_limit >= start_limit
        not_capped_early = end_limit > start_limit or start_limit >= start_ceiling * 0.95
        passed = climbed and not_capped_early
        metrics = {"start_limit": round(start_limit, 2), "end_limit": round(end_limit, 2),
                   "safety_ceiling": start_ceiling, "climbed": climbed}
    finally:
        core.stop_monitor()
        workload.cleanup(data_dir)
    _record("5_high_spec_device", passed, metrics, args.hardware)


# ══════════════════════════════════════════════════════════════════════════
# Tests 6-8: real separate OS processes over the fake shared backend
# ══════════════════════════════════════════════════════════════════════════
def test_6_fleet_thundering_herd(args, workdir):
    store = workdir / "t6_fleet.json"
    project = args.project
    from testbench.fake_fleet_backend import FileBackend
    import sync_engine.fleet_client as fleet_client
    install(store, "coordinator")
    pool_max = 100
    fleet_client.init_fleet_quota(project, quota_tokens_max=pool_max, quota_refill_rate=0)

    ctx = multiprocessing.get_context("spawn")
    n = args.fleet_instances
    result_files = [workdir / f"t6_result_{i}.json" for i in range(n)]
    procs = []
    for i in range(n):
        p = ctx.Process(target=workers.fleet_lease_worker,
                         args=(PROJECT_ROOT, str(store), f"herd-device-{i}", project,
                               pool_max, str(result_files[i])))
        procs.append(p)
    for p in procs:
        p.start()   # started back-to-back, deliberately no stagger — the "herd"
    for p in procs:
        p.join(timeout=30)

    granted_total = 0
    for rf in result_files:
        if rf.exists():
            granted_total += json.loads(rf.read_text())["granted"]
    passed = granted_total <= pool_max
    metrics = {"instances": n, "requested_each": pool_max, "granted_total": granted_total,
               "pool_max": pool_max}
    _record("6_fleet_thundering_herd", passed, metrics, args.hardware)


def test_7_fault_injection(args, workdir):
    store = workdir / "t7_fleet.json"
    project = args.project
    import sync_engine.fleet_client as fleet_client
    install(store, "coordinator")
    fleet_client.init_fleet_quota(project, quota_tokens_max=100, quota_refill_rate=0)

    ctx = multiprocessing.get_context("spawn")
    victim_result = workdir / "t7_victim.json"
    observer_result = workdir / "t7_observer.json"
    lease_amount = 20
    wait_before_check = 2 * args.tick_interval + 2   # comfortably past the 2x-tick stale window

    victim = ctx.Process(target=workers.fault_injection_victim,
                          args=(PROJECT_ROOT, str(store), "DeadServer", project,
                                lease_amount, str(victim_result)))
    victim.start()
    victim.join(timeout=15)   # victim "dies" (process ends) right after leasing

    observer = ctx.Process(target=workers.fault_injection_observer,
                            args=(PROJECT_ROOT, str(store), "SurvivorServer", project,
                                  args.tick_interval, wait_before_check, str(observer_result)))
    observer.start()
    observer.join(timeout=wait_before_check + 15)

    v = json.loads(victim_result.read_text()) if victim_result.exists() else {}
    o = json.loads(observer_result.read_text()) if observer_result.exists() else {}
    passed = ("DeadServer" in o.get("reclaimed_devices", [])
              and o.get("reclaimed_tokens", 0) == v.get("granted", -1))
    metrics = {"victim_granted": v.get("granted"), "reclaimed_devices": o.get("reclaimed_devices"),
               "reclaimed_tokens": o.get("reclaimed_tokens"), "waited_s": wait_before_check,
               "stale_after_s": 2 * args.tick_interval}
    _record("7_fault_injection", passed, metrics, args.hardware)


def test_8_clock_skew(args, workdir):
    store = workdir / "t8_fleet.json"
    project = args.project
    install(store, "coordinator")

    ctx = multiprocessing.get_context("spawn")
    cooldown_duration = max(6.0, 2 * args.tick_interval)
    writer_result = workdir / "t8_writer.json"
    checker_result = workdir / "t8_checker.json"

    writer = ctx.Process(target=workers.cooldown_writer,
                          args=(PROJECT_ROOT, str(store), "CooldownSource", project,
                                cooldown_duration, str(writer_result)))
    writer.start()
    writer.join(timeout=10)
    wrote_at = json.loads(writer_result.read_text())["wrote_cooldown_at"] if writer_result.exists() \
        else time.time()

    # Absolute epoch targets anchored to the writer's real write time, not
    # relative sleeps in the checker — process-spawn/import overhead is
    # itself real and shouldn't be able to eat into (or fake a pass on)
    # the check windows.
    target_epochs = [wrote_at + 2.0, wrote_at + cooldown_duration + 4.0]
    checker = ctx.Process(target=workers.cooldown_checker,
                           args=(PROJECT_ROOT, str(store), "SkewedDevice", project,
                                 999_999.0, target_epochs, str(checker_result)))
    checker.start()
    checker.join(timeout=(target_epochs[-1] - time.time()) + 20)

    c = json.loads(checker_result.read_text()) if checker_result.exists() else {"checks": []}
    results = c.get("checks", [])
    active_early = results[0]["active"] if len(results) > 0 else None
    active_late = results[1]["active"] if len(results) > 1 else None
    passed = active_early is True and active_late is False
    metrics = {"cooldown_duration_s": cooldown_duration, "local_clock_offset_s": 999_999.0,
               "active_early": active_early, "active_late": active_late, "raw_checks": results}
    _record("8_clock_skew", passed, metrics, args.hardware)


ALL_TESTS = {
    "1": test_1_small_file_burst, "2": test_2_huge_single_payload,
    "3": test_3_mixed_workload, "4": test_4_low_spec_device,
    "5": test_5_high_spec_device, "6": test_6_fleet_thundering_herd,
    "7": test_7_fault_injection, "8": test_8_clock_skew,
}


def main():
    ap = argparse.ArgumentParser(description="MPSAS throttling test bench")
    ap.add_argument("--tests", default="1,2,3,4,5,6,7,8",
                     help="comma-separated test numbers to run, e.g. 1,2,4,5")
    ap.add_argument("--hardware", default="local-bench",
                     help="label recorded with results, e.g. 'dev-laptop-2026'")
    ap.add_argument("--project", default="bench-project")
    ap.add_argument("--tick-interval", type=float, default=2.0,
                     help="throttle_monitor tick interval in seconds (guide default 5)")
    ap.add_argument("--duration", type=float, default=30.0,
                     help="seconds per single-device test (1-5); guide wants >=300 for a real pass")
    ap.add_argument("--full", action="store_true",
                     help="use guide-length durations (300s per single-device test) instead of --duration")
    ap.add_argument("--fleet-instances", type=int, default=3, help="devices for test 6")
    ap.add_argument("--huge-mb", type=int, default=200, help="size of the huge-payload test file")
    ap.add_argument("--small-burst-floor", type=float, default=9000.0,
                     help="pass floor for measured files/hour in test 1 (guide: 9000)")
    ap.add_argument("--workdir", default=None, help="scratch dir (default: temp dir, auto-cleaned)")
    args = ap.parse_args()
    if args.full:
        args.duration = 300.0

    selected = [ALL_TESTS[t.strip()] for t in args.tests.split(",") if t.strip() in ALL_TESTS]
    if not selected:
        print("No valid tests selected."); sys.exit(2)

    workdir = Path(args.workdir) if args.workdir else Path(tempfile.mkdtemp(prefix="mpsas_bench_"))
    workdir.mkdir(parents=True, exist_ok=True)
    print(f"[bench] workdir={workdir} hardware={args.hardware!r} tick_interval={args.tick_interval}s "
          f"duration={args.duration}s tests={args.tests}\n")

    try:
        for fn in selected:
            try:
                fn(args, workdir)
            except Exception as e:
                _record(fn.__name__, False, {"error": repr(e)}, args.hardware)
    finally:
        if not args.workdir:
            shutil.rmtree(workdir, ignore_errors=True)

    print(f"\n{len(_PASS)}/{len(selected)} passed.")
    if _FAIL:
        print(f"FAILED: {_FAIL}")
    print("\nReminder: this bench does not by itself clear CAUTION_REFERENCE.md rule #11 — "
          "see MPSAS_Real_Hardware_Test_Guide.md for the real-hardware sign-off protocol.")
    sys.exit(1 if _FAIL else 0)


if __name__ == "__main__":
    main()
