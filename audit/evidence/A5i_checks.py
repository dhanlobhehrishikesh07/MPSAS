"""A5 part 9: property, fault and thread checks for worker_pool.py and fleet_client.py.
Run from the repository root (needs hypothesis and psutil). Firebase is an in-memory fake."""
import logging, sys, threading, time
sys.dont_write_bytecode = True
sys.path.insert(0, ".")
import debug_logger
debug_logger.logger.setLevel(logging.CRITICAL + 1)
from hypothesis import given, settings, strategies as st
from sync_engine import fleet_client as fc
from sync_engine.worker_pool import ElasticWorkerPool
from sync_engine.thread_registry import ThreadRegistry

def wait(cond, t=8):
    end = time.time() + t
    while time.time() < end:
        if cond(): return True
        time.sleep(0.005)
    return False

print("--- worker pool")
ops = st.lists(st.one_of(st.just(("task", 0)), st.tuples(st.just("size"), st.integers(1, 8)),
                         st.tuples(st.just("close"), st.integers(0, 1))), max_size=30)
@settings(max_examples=60, deadline=None, database=None, derandomize=True)
@given(st.integers(1, 6), ops)
def pool_model(start, seq):
    p = ElasticWorkerPool("t", start, registry=ThreadRegistry())
    ran, accepted, dropped, limit = [], 0, 0, start
    for op, n in seq:
        if op == "task": accepted += p.submit(ran.append, 1)
        elif op == "size": limit = p.resize(n)
        else: dropped += len(p.close(drop_queued=bool(n))); p.reopen()
    assert wait(lambda: len(ran) + dropped == accepted), "task lost"
    assert wait(lambda: p.worker_count == limit), "worker count %d != %d" % (p.worker_count, limit)
    assert wait(lambda: p._value == limit), "permits %d != %d" % (p._value, limit)
    p.shutdown(deadline_s=2, grace_s=2); assert p.worker_count == 0
try: pool_model(); print("PASS 60 random sequences: no task lost, workers and permits match the limit")
except Exception as e: print("FAIL", str(e)[:300])

threading.excepthook = lambda a: None
p = ElasticWorkerPool("t", 1, registry=ThreadRegistry())
def leave(): raise SystemExit
ran = []
p.submit(leave); time.sleep(0.3); p.submit(ran.append, 1); time.sleep(1.5)
print("task raises SystemExit: later task ran =", bool(ran), "| workers reported =", p.worker_count)

print("--- fleet leases")
db, lock, fail = {}, threading.Lock(), set()
def tx(path, f):
    with lock:
        new = f(db.get(path))
        if path in fail: return None
        db[path] = new
        return new
fc._fb_transaction, fc._fb_get, fc.get_device_name = tx, db.get, lambda: "d1"
P, L = "Fleet/p/quota_tokens", "Fleet/p/leases/d1"

@settings(max_examples=300, deadline=None, database=None, derandomize=True)
@given(st.integers(0, 1000), st.lists(st.integers(-5, 1200), max_size=30))
def conserve(start, reqs):
    db.clear(); db[P] = start; got = 0
    for r in reqs:
        g = fc.try_lease("p", r); assert 0 <= g <= max(0, r); got += g
    assert db[P] >= 0 and db[P] + got == start == db[P] + db.get(L, {}).get("tokens", 0)
conserve(); print("PASS pool + leased = start, never negative")

db.clear(); db[P] = 1000; res = []
ts = [threading.Thread(target=lambda: res.append(sum(fc.try_lease("p", 7) for _ in range(50)))) for _ in range(8)]
[t.start() for t in ts]; [t.join() for t in ts]
print("8 threads: pool", db[P], "+ granted", sum(res), "= 1000 :", db[P] + sum(res) == 1000)

def case(label, failing, fn):
    db.clear(); db[P] = 500; db[L] = {"tokens": 100, "last_heartbeat": 0}; fail.clear(); fail.add(failing)
    out = fn(); print(f"{label}: returned {out} | pool {db[P]} + lease {db[L]['tokens']} = {db[P] + db[L]['tokens']} (before: 600)")
    fail.clear()
case("reclaim, zeroing the lease FAILS", L, lambda: fc._reclaim_one_lease("p", "d1"))
case("reclaim, returning to the pool fails", P, lambda: fc._reclaim_one_lease("p", "d1"))
case("lease, recording the lease fails", L, lambda: fc.try_lease("p", 50))
