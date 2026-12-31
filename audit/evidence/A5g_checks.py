"""A5 part 7: property, fault-injection and thread checks for gate.py, utils.py, thread_registry.py.
Run from the repository root (needs hypothesis and psutil)."""
import builtins, hashlib, logging, math, sys, tempfile, threading, pathlib
sys.dont_write_bytecode = True
sys.path.insert(0, ".")
import debug_logger
debug_logger.logger.setLevel(logging.CRITICAL + 1)
from hypothesis import given, settings, strategies as st
from sync_engine import gate, utils, thread_registry as tr

def run(name, fn):
    try:
        fn(); print("PASS", name)
    except Exception as e:
        print("FAIL", name, type(e).__name__, str(e)[:200])

pos = st.floats(0.001, 1e4)
samples = st.lists(st.tuples(st.booleans(), st.floats(0, 1e7)), max_size=120)

@settings(max_examples=300, deadline=None, database=None, derandomize=True)
@given(pos, pos, samples, st.integers(1, 30))
def limits(a, b, events, every):
    g = gate.Gate("bandwidth", min(a, b), max(a, b))
    for i, (ok, lat) in enumerate(events):
        g.record_sample(ok, lat)
        if i % every == 0:
            before = g.current_limit; after = g.evaluate()
            assert g.floor <= after <= g.safety_ceiling
            assert after <= before * 1.05 + 1e-9

@settings(max_examples=300, deadline=None, database=None, derandomize=True)
@given(st.lists(st.floats(0, 1e9), min_size=1, max_size=200))
def p95(v):
    assert gate._percentile(v, 95) == sorted(v)[(len(v) * 95 + 99) // 100 - 1]

@settings(max_examples=300, deadline=None, database=None, derandomize=True)
@given(st.floats(0.001, 100), st.lists(st.floats(1, 1e6), min_size=1, max_size=19))
def blend(seed, lats):
    g = gate.Gate("bandwidth", 1, 10); g.seed_bootstrap(seed)
    for x in lats: g.record_sample(True, x)
    vals = [seed] + [x / 1000 for x in lats]
    assert min(vals) - 1e-9 <= g.current_p95_latency_seconds() <= max(vals) + 1e-9

@settings(max_examples=200, deadline=None, database=None, derandomize=True)
@given(st.lists(st.sampled_from(["reg", "done", "fail", "drop"]), max_size=60))
def registry(ops):
    r, model = tr.ThreadRegistry(), {}
    for op in ops:
        if op == "reg": model[r.register(threading.current_thread(), "p")] = tr.RUNNING
        elif model:
            k = next(iter(model))
            if op == "drop": r.unregister(k); del model[k]
            else: model[k] = tr.DONE if op == "done" else tr.FAILED; r.set_status(k, model[k])
        assert r.count_active() == sum(s == tr.RUNNING for s in model.values()) == len(r.list_active())

@settings(max_examples=200, deadline=None, database=None, derandomize=True)
@given(st.floats(0, 100), st.floats(0, 100))
def headroom(cpu, mem):
    class M: percent = mem
    old = utils.psutil.cpu_percent, utils.psutil.virtual_memory
    utils.psutil.cpu_percent = lambda interval=None: cpu
    utils.psutil.virtual_memory = lambda: M
    try: assert 0 <= utils._get_system_headroom() <= 1
    finally: utils.psutil.cpu_percent, utils.psutil.virtual_memory = old

for n, f in [("gate limit stays in [floor, ceiling], rises at most 5%", limits), ("p95 is nearest-rank", p95),
             ("blended latency stays within its inputs", blend), ("registry counts match a model", registry),
             ("headroom stays in [0, 1]", headroom)]:
    run(n, f)

@settings(max_examples=300, deadline=None, database=None, derandomize=True)
@given(st.floats(0.01, 1e5), st.floats(0.001, 1000), st.integers(1, 1 << 27))
def lanes(rate, p95s, chunk):
    for unit, per in (("mbps", 1048576 / 8), ("mb_per_sec", 1048576)):
        got = gate.bdp_lanes(gate.rate_to_bytes_per_sec(rate, unit), p95s, chunk)
        assert math.isclose(got, rate * per * p95s / chunk, rel_tol=1e-9)

run("lane count matches throughput x latency / chunk, both units", lanes)

print("--- gate fed bad latencies")
for bad in (float("nan"), float("inf"), -5.0):
    g = gate.Gate("bandwidth", 1, 10, window_size=20)
    g.record_sample(True, bad)
    for _ in range(100): g.record_sample(True, 100)
    g.evaluate()
    print("one", bad, "then 100 good samples: blended p95 =", g.current_p95_latency_seconds(),
          "| after window drop, ewma =", g.ewma_p95_seconds)

print("--- hash with injected faults")
p = pathlib.Path(tempfile.mkdtemp()) / "f.bin"; data = b"x" * 300000; p.write_bytes(data)
real = hashlib.sha256(data).hexdigest(); empty = hashlib.sha256().hexdigest()
real_open = builtins.open
def locked(*a, **k):
    if a[0] == p: raise PermissionError("locked")
    return real_open(*a, **k)
class Half:
    def __init__(self): self.f, self.n = real_open(p, "rb"), 0
    def __enter__(self): return self
    def __exit__(self, *a): self.f.close()
    def read(self, k):
        self.n += 1
        if self.n > 2: raise OSError("read error")
        return self.f.read(k)
for name, opener in [("file locked at open", locked), ("error after 128 KiB", lambda *a, **k: Half() if a[0] == p else real_open(*a, **k))]:
    builtins.open = opener
    try: out = utils._sha256(p); print(name, "-> returned a digest, no exception; correct:", out == real, "| is the empty-file digest:", out == empty)
    except Exception as e: print(name, "-> raised", type(e).__name__)
    finally: builtins.open = real_open

print("--- record_sample from threads while evaluate runs")
sys.setswitchinterval(1e-6)
g = gate.Gate("bandwidth", 1, 10, window_size=20, cooldown_ticks=0)
for _ in range(20): g.record_sample(True, 1)
stop, errs = threading.Event(), []
def writer():
    while not stop.is_set(): g.record_sample(True, 1)
ts = [threading.Thread(target=writer) for _ in range(4)]; [t.start() for t in ts]
for i in range(20000):
    try: g.evaluate()
    except RuntimeError as e: errs.append(str(e))
stop.set(); [t.join() for t in ts]
print("evaluate calls: 20000 | RuntimeError:", len(errs), errs[:1])
