"""A5 part 11: fault and timing checks for apply_ops.py, calibration.py and throttle_monitor.py.
Run from the repository root (needs psutil, watchdog). Firebase, Drive and the project folder are fakes."""
import logging, pathlib, sys, tempfile, threading, time, types
sys.dont_write_bytecode = True
sys.path.insert(0, ".")
import debug_logger
debug_logger.logger.setLevel(logging.CRITICAL + 1)
from sync_engine import apply_ops as ao, state, watcher, throttle_monitor as tm, calibration as cal
from sync_engine import transfer_control

tmp = pathlib.Path(tempfile.mkdtemp())
inv = {"files": {}, "folders": {}}
ao.get_local_inventory = lambda p: inv
ao.save_local_inventory = lambda p, i: None

print("--- new file at a path that a remote delete removed")
f = tmp / "report.txt"; f.write_text("old")
ao.uuid_to_local_path = lambda p, u: f
ao._apply_delete("p", "u1", {})
time.sleep(4)
f.write_text("new work by the user")
sent = []
watcher.sync_create_file = lambda *a, **k: sent.append(a)
watcher.gate_before_dispatch = lambda p: None
watcher.find_uuid_by_name = lambda *a: None
w = watcher._ProjectWatcher("p", threading.Event()); w.proj_dir = tmp
ev = types.SimpleNamespace(src_path=str(f), is_directory=False)
w.on_created(ev); w.on_modified(ev)
print("still marked after 4 s:", state._is_receiver_path(f), "| uploads started:", len(sent))
g = tmp / "other.txt"; g.write_text("x")
w.on_created(types.SimpleNamespace(src_path=str(g), is_directory=False))
print("control, a path never deleted: uploads started:", len(sent))

print("--- remote folder delete with a local file that was never synced")
d = tmp / "folder"; d.mkdir(); mine = d / "never_uploaded.txt"; mine.write_text("only copy")
ao.uuid_to_local_path = lambda p, u: d
ao._collect_recursive_uuids = lambda p, u: [u]
ao._apply_delete("p", "F", {"recursive": True})
print("local-only file still exists:", mine.exists(), "| copies kept:", len(list(tmp.rglob("never_uploaded*"))))

print("--- one PermissionError while writing a downloaded chunk")
s = tmp / "s.part"; s.write_bytes(b"\0" * 3)
import builtins
real_open, n = builtins.open, []
def once(*a, **k):
    n.append(1)
    if len(n) == 1: raise PermissionError("locked by scanner")
    return real_open(*a, **k)
ao.report_chunk_result = lambda *a: None
builtins.open = once; ok = ao._write_chunk_with_backoff(s, b"abc", 0, "u"); builtins.open = real_open
print("written:", ok, "| attempts:", len(n))

def run_download(pool_closed, wait):
    state.PROJECT_SYNC_STATE["p"] = {"transfer": {"u2": {"chunks": {"0": {"status": "READY", "gdrive_id": "g", "hash": "h"}}}}}
    if pool_closed: ao.DOWNLOAD_CHUNK_POOL.close()
    t = threading.Thread(target=ao._download_file_chunks, daemon=True,
                         args=("p", "u2", tmp / "u2.part", tmp / "u2", 1, "x", "1", {}))
    t.start(); t.join(wait)
    return t.is_alive()

print("--- download asks a closed chunk pool for work during a stop")
transfer_control.ABORT.clear()
alive = run_download(True, 5)
transfer_control.ABORT.set(); time.sleep(1)
print("download thread alive after 5 s:", alive, "| alive after abort was set:",
      any(t.is_alive() and "_download" in str(getattr(t, "_target", "")) for t in threading.enumerate()))
transfer_control.ABORT.clear(); ao.DOWNLOAD_CHUNK_POOL.reopen()

print("--- probe value when a fleet cooldown starts on the next tick")
class G:
    safety_ceiling, current_limit, last_sample_monotonic = 40, 4, 10**12
    def evaluate(self): return 100
    def in_decrease_state(self): return False
    def current_p95_latency_seconds(self): return 1.0
tm.LOCAL_GATES.clear(); tm.LOCAL_GATES.update(admission=G())
cool = [False]
tm.fleet_client.is_global_cooldown_active = lambda p: cool[0]
tm.fleet_client.try_lease = lambda p, r: r
for name in ("resize_transfer_semaphore", "resize_large_payload_semaphore", "resize_sync_dispatch_pool"):
    setattr(tm, name, lambda v: None)
ao.resize_download_pool = ao.resize_download_chunk_pool = lambda v: None
tm._current_baseline_mbps_large = lambda: None
N = tm.SMALL_POOL_PROBE_INTERVAL_TICKS
tm._run_tick("p", N - 1, 5); before = tm.get_gate4_limit()
tm._run_tick("p", N, 5); probe = tm.get_gate4_limit()
cool[0] = True
held = []
for i in range(1, 4): tm._run_tick("p", N + i, 5); held.append(tm.get_gate4_limit())
print("before probe:", before, "| probe tick:", probe, "| next cooldown ticks:", held)

print("--- monitor stopped while a tick is slow, then started again")
tm.initialize_local_gates = lambda: None
tm.fleet_client.init_fleet_quota = lambda p: None
release = threading.Event()
tm._run_tick = lambda *a: release.wait(10)
alive = lambda: sum(t.name == "ThrottleMonitor" and t.is_alive() for t in threading.enumerate())
tm.start_monitor("p", 0.05); time.sleep(0.3)
tm.stop_monitor(timeout=0.2); tm.start_monitor("p", 0.05); time.sleep(0.3)
release.set(); time.sleep(0.5)
print("monitor threads running after stop + start:", alive())
tm.stop_monitor()

print("--- Drive unreachable at first calibration")
cal.SERVER_DIR = tmp
calls = []
cal._sample_cpu_ram_baseline = lambda: (1.0, 1.0, 8000.0)
cal._sample_bandwidth_baseline = lambda: (calls.append(1), (None, None, None, None))[1]
cal._sample_disk_baseline = lambda: (100.0, [100.0], 100.0)
cal._sample_large_payload_baseline = lambda: ([], [])
state.LOCAL_GATES.clear()
a = state.initialize_local_gates()["bandwidth"].safety_ceiling
b = state.initialize_local_gates()["bandwidth"].safety_ceiling
print("bandwidth ceiling:", a, "| after a second monitor start:", b, "| calibrations run:", len(calls))
