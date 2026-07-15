"""
testbench/workers.py
──────────────────────
Top-level (picklable) worker functions run in separate OS processes via
multiprocessing, one real process per simulated fleet "device". Each
worker imports sync_engine fresh (spawn context, no shared memory with the
parent) and installs the fake_fleet_backend seam pointed at a shared JSON
file, then calls the SAME real fleet_client functions production code
calls. The only thing faked is the Firebase transport; the coordination
logic under test is 100% real.
"""
import json
import sys
import time
from pathlib import Path


def _setup(project_root: str, store_path: str, device_name: str, local_clock_offset_s: float = 0.0):
    sys.path.insert(0, project_root)
    from testbench.fake_fleet_backend import install
    import sync_engine.fleet_client as fleet_client
    install(store_path, device_name, local_clock_offset_s=local_clock_offset_s)
    return fleet_client


def _write_result(result_path: str, data: dict):
    Path(result_path).write_text(json.dumps(data))


def fleet_lease_worker(project_root, store_path, device_name, project, requested, result_path):
    """Test 6: one 'device' asking for `requested` tokens as part of a
    thundering herd. Real process, real try_lease() call.
    """
    fc = _setup(project_root, store_path, device_name)
    fc.init_fleet_quota(project)
    granted = fc.try_lease(project, requested)
    _write_result(result_path, {"device": device_name, "requested": requested, "granted": granted})


def fault_injection_victim(project_root, store_path, device_name, project, lease_amount, result_path):
    """Test 7: this device leases tokens, records the lease, then the
    process simply ends — no graceful shutdown, no further heartbeat.
    That's the real-world equivalent of the guide's 'kill that
    process/machine outright': whatever state it last wrote is exactly
    what a dead process leaves behind, because that's literally what
    happened here.
    """
    fc = _setup(project_root, store_path, device_name)
    fc.init_fleet_quota(project)
    granted = fc.try_lease(project, lease_amount)
    _write_result(result_path, {"device": device_name, "granted": granted, "died_at": time.time()})
    # No stop_monitor(), no final heartbeat — process exits here.


def fault_injection_observer(project_root, store_path, device_name, project,
                              tick_interval, wait_before_check, result_path):
    """Test 7: a surviving device, waiting the real clock time a stale
    victim should take to get reclaimed, then calling the real
    reclaim_stale_leases().
    """
    fc = _setup(project_root, store_path, device_name)
    time.sleep(wait_before_check)
    reclaimed_devices, reclaimed_tokens = fc.reclaim_stale_leases(
        project, stale_after_seconds=2 * tick_interval, tick_interval=tick_interval)
    _write_result(result_path, {
        "reclaimed_devices": reclaimed_devices, "reclaimed_tokens": reclaimed_tokens,
        "waited_s": wait_before_check,
    })


def cooldown_writer(project_root, store_path, device_name, project, duration_s, result_path):
    """Test 8: one real process broadcasts a global cooldown."""
    fc = _setup(project_root, store_path, device_name)
    fc.write_global_cooldown(project, duration_s, "testbench-8-clock-skew")
    _write_result(result_path, {"device": device_name, "wrote_cooldown_at": time.time()})


def cooldown_checker(project_root, store_path, device_name, project,
                      local_clock_offset_s, target_epochs, result_path):
    """Test 8: a SEPARATE real process, with its own local wall clock
    deliberately skewed by `local_clock_offset_s` (a real monkeypatch of
    time.time() inside this process only — every other process/the shared
    store clock is untouched), checking is_global_cooldown_active() at
    each of `target_epochs` (absolute, real unskewed epoch timestamps
    computed by the parent from the writer's actual write time).

    Uses time.monotonic() (never patched) to hit those absolute targets
    accurately regardless of process-spawn overhead or the time.time()
    skew applied below — a naive 'sleep(2), sleep(7)' relative schedule
    is fragile against real spawn/import latency, which is itself a
    genuine real-world timing effect worth not confusing with a logic bug.
    Must behave identically to an unskewed device, since the guide's
    rule #5 requires server timestamps only.
    """
    t_real0 = time.time()
    t_mono0 = time.monotonic()
    fc = _setup(project_root, store_path, device_name, local_clock_offset_s=local_clock_offset_s)
    results = []
    for target_epoch in target_epochs:
        mono_target = t_mono0 + (target_epoch - t_real0)
        remaining = mono_target - time.monotonic()
        if remaining > 0:
            time.sleep(remaining)
        results.append({"target_epoch": target_epoch, "active": fc.is_global_cooldown_active(project)})
    _write_result(result_path, {"device": device_name, "checks": results,
                                 "local_clock_offset_s": local_clock_offset_s})
