"""A5 part 24: Section 7 guide claims against the real _run_tick. Fleet and pool resizes are faked.
Run from the repository root: python audit/evidence/A5x_checks.py"""
import pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))
import sync_engine.apply_ops as ap
import sync_engine.state as state
import sync_engine.throttle_monitor as tm
from sync_engine.gate import Gate

sizes = {}
tm.resize_transfer_semaphore = lambda n: sizes.__setitem__("small", n)
tm.resize_large_payload_semaphore = lambda n: sizes.__setitem__("large", n)
tm.resize_sync_dispatch_pool = lambda n: sizes.__setitem__("dispatch", n)
ap.resize_download_pool = lambda n: sizes.__setitem__("download", n)
ap.resize_download_chunk_pool = lambda n: sizes.__setitem__("download_chunk", n)
fc = tm.fleet_client
fc.is_global_cooldown_active = lambda p: False
fc.try_lease = lambda p, n: n
fc.apply_token_refill = fc.write_heartbeat = fc.reclaim_stale_leases = lambda *a, **k: None
tm._fire_bandwidth_probe = lambda: None


def gates(limit):
    g = {"admission": Gate("admission", floor=2, safety_ceiling=64),
         "bandwidth": Gate("bandwidth", floor=1, safety_ceiling=1000),
         "disk_io": Gate("disk_io", floor=1, safety_ceiling=1000)}
    g["admission"].current_limit = limit
    state.LOCAL_GATES.clear()
    state.LOCAL_GATES.update(g)
    return g


def fill(gate, ok):
    for _ in range(gate.window.maxlen):
        gate.record_sample(ok, 50.0)


print("1. Probe on the same tick as a local decrease (7C.2, 7C.3)")
for tick in (11, 12):
    g = gates(16)
    fill(g["admission"], False)
    tm._run_tick("p", tick, 5)
    print(f"  tick {tick}: admission 16 -> {g['admission'].current_limit:g}, vetoing="
          f"{g['admission'].in_decrease_state()}, pool sizes {sizes}")

print("2. Does a clean probe change the next limit (7C.4 test 3)")
for name, tick in (("without probe", 11), ("with probe", 12)):
    g = gates(8)
    fill(g["admission"], True)
    tm._run_tick("p", tick, 5)
    size = sizes["small"]
    tm._run_tick("p", 13, 5)
    print(f"  {name}: probe tick pool {size}, next pool {sizes['small']}, admission {g['admission'].current_limit:.3f}")

print("3. One clean window, then no further samples (7A.3)")
g = gates(4)
fill(g["admission"], True)
for t in range(1, 61):
    g["admission"].evaluate()
    if t in (1, 12, 36, 60):
        print(f"  after {t} ticks ({t*5}s): limit {g['admission'].current_limit:.2f}, samples seen {g['admission'].samples_seen}")
