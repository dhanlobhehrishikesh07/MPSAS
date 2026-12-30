"""A4 experiments on the control loop: real gate, throttle_monitor and fleet_client code.
Faked: Firebase (one dict), clocks, thread pools (only their sizes are recorded), gate samples.
Run from the repository root:  python audit/evidence/A4_control.py
Level: simulated."""
import logging, os, sys, tempfile, time
from pathlib import Path
sys.path.insert(0, os.getcwd())
import sync_engine.throttle_monitor as M
from sync_engine import apply_ops as A, sync_ops as S, state, fleet_client as F, calibration as C
from sync_engine.gate import Gate

DB, NOW, ME, SIZES = {}, [0.0], ["d0"], {}
F._fb_get = lambda p: DB.get(p) if p != f"Fleet/p/leases" else {k.split("/")[-1]: v for k, v in DB.items() if k.startswith(p + "/")}
def tx(p, fn): DB[p] = fn(DB.get(p)); return DB[p]
F._fb_transaction = tx
F._fb_update = lambda p, d: DB.update({f"{p}/{k}": v for k, v in d.items()})
F._get_server_now_ms = lambda: int(NOW[0] * 1000)
F._sv_timestamp = lambda: int(NOW[0] * 1000)
F.get_device_name = lambda: ME[0]
def rec(key): return lambda n: SIZES.__setitem__(key, n)
M.resize_transfer_semaphore = rec("up"); M.resize_large_payload_semaphore = rec("large")
M.resize_sync_dispatch_pool = rec("dispatch")
A.resize_download_pool = rec("files_down"); A.resize_download_chunk_pool = rec("down")
M._fire_bandwidth_probe = lambda: None

class Device:
    def __init__(self, name, floor=8, ceiling=64, bw_floor=40.0, bw_ceiling=400.0):
        self.name, self.g4 = name, floor
        self.gates = {"admission": Gate("admission", floor, ceiling),
                      "bandwidth": Gate("bandwidth", bw_floor, bw_ceiling),
                      "disk_io": Gate("disk_io", 20.0, 200.0)}
    def feed(self, gate, ok=True, ms=800.0, n=20):
        for _ in range(n): self.gates[gate].record_sample(ok, ms)
    def tick(self, i):
        ME[0] = self.name
        state.LOCAL_GATES.clear(); state.LOCAL_GATES.update(self.gates)
        M._gate4_limit = self.g4; SIZES.clear()
        M._run_tick("p", i, 5.0)
        self.g4 = M.get_gate4_limit()
        return dict(SIZES)

def reset(**kv):
    DB.clear(); NOW[0] = 1000.0
    DB.update({f"Fleet/p/{k}": v for k, v in kv.items()})

print("== F-004: two failures once, then no new samples")
g = Gate("admission", 1, 64); g.current_limit = 64.0
for i in range(20): g.record_sample(i >= 2, 800)
seq = [round(g.evaluate(), 1) for _ in range(24)]
print("limit per tick:", seq[::4], "final", seq[-1])

print("== F-003 / E-02: every bandwidth sample fails, floor 40 Mbit/s, admission 16 lanes")
d = Device("d0", floor=4); d.gates["admission"].current_limit = 16.0; d.gates["bandwidth"].current_limit = 400.0
reset(); d.feed("admission", ms=1)
seq = []
for i in range(1, 7):
    NOW[0] += 5; d.feed("bandwidth", ok=False); seq.append(d.tick(i)["up"])
print("upload lanes over 30 s:", seq, "| bandwidth limit now", d.gates["bandwidth"].current_limit, "Mbit/s")

print("== E-02: 20% of Drive requests answer 429 (real drive_upload_chunk and retries)")
import random
from googleapiclient.errors import HttpError
from sync_engine import drive_client as DC
class R: status = 429; reason = "rate"
class Svc:
    def __init__(self): self.rng, self.calls, self.n429 = random.Random(1), 0, 0
    def files(self): return self
    def create(self, **k): return self
    def execute(self):
        self.calls += 1
        if self.rng.random() < 0.2: self.n429 += 1; raise HttpError(R(), b"")
        return {"id": "x"}
svc, slept = Svc(), [0.0]
class T:
    time = staticmethod(time.time)
    monotonic = staticmethod(lambda: time.monotonic() + slept[0])
    def sleep(self, s): slept[0] += s
DC.time = T()
d = Device("d0"); reset()
start = d.gates["bandwidth"].current_limit = 100.0
for i in range(1, 7):
    NOW[0] += 5; d.feed("admission", ms=1)
    for _ in range(20):
        t0 = T.monotonic(); ok = bool(DC.drive_upload_chunk(svc, b"x", "c"))
        d.gates["bandwidth"].record_sample(ok, (T.monotonic() - t0) * 1000 + 800)
    d.tick(i)
print(f"429 share {svc.n429 / svc.calls:.0%} | bandwidth limit {start} -> {d.gates['bandwidth'].current_limit:.1f} | lanes now {d.g4}")

print("== F-007 / E-02: cooldown flag set by hand")
d = Device("d0"); d.g4 = 30; reset(global_cooldown_until=10**12)
print("lanes before 30, during cooldown:", d.tick(1)["up"])

print("== E-04 / F-013: steady good conditions, one device, 36 ticks (3 min)")
d = Device("d0"); reset(); seq = []
for i in range(1, 37):
    NOW[0] += 5; d.feed("admission", ms=1); d.feed("bandwidth"); seq.append(d.tick(i)["up"])
print("lanes:", seq, f"\nprobe at tick 12: {seq[10]} -> {seq[11]}")

print("== F-013: tick 12 probe when only 10 tokens are left")
d = Device("d0"); d.gates["admission"].current_limit = 16.0; reset(quota_tokens=10)
p = d.tick(12)
print("granted", DB["Fleet/p/leases/d0"]["tokens"], "-> upload lanes", p["up"])

print("== F-015: pools together against the lease, one device")
if True:
    d = Device("d0"); d.gates["admission"].current_limit = 16.0; reset()
    NOW[0] += 5; p = d.tick(1)
    total = p["up"] + p["down"] + p["large"]
    print("granted", DB["Fleet/p/leases/d0"]["tokens"], "| pools", p, "| chunk lanes", total)

def fleet(n, ticks, pool_max, rate, admission):
    reset(quota_tokens_max=pool_max, quota_refill_rate=rate, quota_tokens=pool_max)
    ds = [Device(f"d{k}") for k in range(n)]
    for k, d in enumerate(ds): d.gates["admission"].current_limit = float(admission[k])
    totals, asked = [], []
    mins = [10**9] * n
    for i in range(1, ticks + 1):
        NOW[0] += 5; t = 0
        for k, d in enumerate(ds):
            p = d.tick(i); lanes = p["up"] + p["down"] + p["large"]; t += lanes; mins[k] = min(mins[k], p["up"])
        totals.append(t)
    return totals, mins, DB["Fleet/p/quota_tokens"]

print("== E-03: shared pool of 20 lanes, refill 1/s, each device wants 16")
for n in (1, 2, 3):
    t, mins, left = fleet(n, 36, 20, 1, [16] * n)
    print(f"devices {n}: total chunk lanes per tick max {max(t)}, median {sorted(t)[18]} (shared limit 20)")
print("== F-016 / F-006: default refill 5/s, each device wants 16")
reset(); t, mins, left = fleet(3, 36, 1000, 5, [16] * 3)
print("pool left", left, "of 1000 | lease held by d0:", DB["Fleet/p/leases/d0"]["tokens"], "tokens")
print("== F-005: tokens added to the shared pool in one 30 s upkeep round")
for n in (1, 3):
    reset(quota_tokens=0)
    for k in range(n): F.apply_token_refill("p", 30)
    print("devices", n, "-> added", DB["Fleet/p/quota_tokens"])
print("== E-06: one busy device (wants 64) and two small ones (8), pool 20, refill 1/s")
t, mins, _ = fleet(3, 60, 20, 1, [64, 8, 8])
print("lowest upload lanes seen per device over 5 min:", mins)

print("== F-017: large pool with a fresh reading and p95 of one chunk at that speed")
for r in (1, 5, 40):
    d = Device("d0"); state.LOCAL_GATES.clear(); state.LOCAL_GATES.update(d.gates)
    d.feed("bandwidth", ms=10 / r * 1000)
    M.get_local_baseline_mbps_large = lambda: float(r); M._rolling_window_stats = lambda w: (0, 0, 0)
    print(f"{r} MiB/s per stream -> large pool", M._derive_large_payload_pool_target(disk_io_lanes=50, granted=64, large_share_ceiling=16))
print("== F-018: 1 GiB finished within the 45 min window")
M._rolling_window_stats = lambda w: (0, 0, 1024 / 2700); M.get_local_baseline_mbps_large = lambda: 20.0
print(f"baseline used: {M._current_baseline_mbps_large():.2f} MiB/s although the fresh reading is 20")

print("== F-025: healthy lanes at 1.5 MiB/s each, 10 MiB chunks, no failures")
g = Gate("bandwidth", 1, 400); g.current_limit = 100.0
for _ in range(20): g.record_sample(True, 10 / 1.5 * 1000)
print("limit 100 ->", g.evaluate())

print("== P-01: what one increase and one decrease write to the log (DEBUG and above)")
lines = []
class H(logging.Handler):
    def emit(self, r):
        if r.levelno >= logging.DEBUG: lines.append(r.getMessage())
import debug_logger
names = [debug_logger.__dict__[k] for k in debug_logger.__dict__ if isinstance(debug_logger.__dict__[k], logging.Logger)]
for lg in names + [logging.getLogger()]: lg.addHandler(H())
g = Gate("bandwidth", 1, 400); g.current_limit = 100.0
for _ in range(20): g.record_sample(True, 800)
g.evaluate(); print("increase lines:", [l for l in lines if "DECREASE" in l or "evaluate: clean" in l]); lines.clear()
for _ in range(20): g.record_sample(False, 800)
g.evaluate(); print("decrease lines:", [l for l in lines if "DECREASE" in l or "evaluate: clean" in l])
