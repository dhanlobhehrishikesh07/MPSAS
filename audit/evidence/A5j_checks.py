"""A5 part 10: property, fault and thread checks for sync_ops.py and state.py.
Run from the repository root (needs hypothesis and psutil). Firebase and local inventory are fakes."""
import builtins, logging, pathlib, sys, tempfile, threading, time
sys.dont_write_bytecode = True
sys.path.insert(0, ".")
import debug_logger
debug_logger.logger.setLevel(logging.CRITICAL + 1)
from hypothesis import given, settings, strategies as st
from sync_engine import sync_ops as so, state
from sync_engine.pending import DESK

opts = dict(deadline=None, database=None, derandomize=True)
tmp = pathlib.Path(tempfile.mkdtemp()); so.time.sleep = lambda s: None

@settings(max_examples=200, **opts)
@given(st.binary(max_size=200), st.integers(1, 32))
def chunks(data, size):
    so.CHUNK_SIZE = size; p = tmp / "c"; p.write_bytes(data)
    n = max(1, (len(data) + size - 1) // size)
    assert b"".join(so._read_chunk_with_backoff(p, i)[0] for i in range(n)) == data
chunks(); print("PASS chunks read back to the original file")

real_open, calls = builtins.open, []
def flaky(*a, **k):
    calls.append(1)
    if len(calls) < 3: raise PermissionError("locked")
    return real_open(*a, **k)
(tmp / "c").write_bytes(b"abc"); so.CHUNK_SIZE = 10
builtins.open = flaky; out = so._read_chunk_with_backoff(tmp / "c", 0)[0]; builtins.open = real_open
print("locked twice, then readable: got", out, "after", len(calls), "opens")

@settings(max_examples=300, **opts)
@given(st.lists(st.text("0123456789", min_size=4, max_size=4), min_size=1))
def applied(ids):
    state._journal_last_applied.clear()
    for g in ids: state.set_last_applied_gsid("u", g)
    assert state.get_last_applied_gsid("u") == max(ids)
applied(); print("PASS last applied id is the largest seen")

ts = [threading.Thread(target=lambda: [state.record_file_completed(2, 5) for _ in range(500)]) for _ in range(8)]
[t.start() for t in ts]; [t.join() for t in ts]
f, b = state.get_recent_completions(60); print("8 threads: files", len(f), "chunks", sum(f), "bytes", sum(b), "(expect 4000 8000 20000)")

print("--- folder create and delete while Firebase is unavailable")
saved = []
so._next_gsid = lambda p: "1"; so.get_device_name = lambda: "d"
so.get_local_inventory = lambda p: {"files": {"x": {}}, "folders": {}}
so.save_local_inventory = lambda p, inv: saved.append(inv)
for label, ref in (("no reference", None), ("update raises", type("R", (), {"update": lambda s, d: (_ for _ in ()).throw(ConnectionError("down"))})())):
    so._fb_ref = lambda path: ref
    for name, fn in (("create folder", lambda: so.sync_create_folder("p", "new")), ("delete file", lambda: so.sync_delete("p", "x"))):
        try: fn(); err = None
        except Exception as e: err = type(e).__name__
        print(f"{label}, {name}: raised {err} | inventory saved: {bool(saved)} | pending entries: {DESK.count()}")

print("--- upload still running after the janitor's stale-mark cleanup")
key, real_time = "k", time.time
state._mark_sender_uploading(key)
state.time.time = lambda: real_time() + 21 * 60
state._reap_stale_sender_marks(); state.time.time = real_time
print("mark still present after 21 minutes:", state._is_sender_uploading(key))

print("--- window refresh requests within 0.5 s")
shown, value = [], [0]
class Root:
    def after(self, ms, cb): cb()
state.set_gui_root(Root()); state.set_gui_callback(lambda: shown.append(value[0]))
for value[0] in (1, 2, 3): state._fire_gui_update()
time.sleep(0.8); print("values changed to 1,2,3; window was refreshed with", shown)
