"""C2: checks from the full read of the start, stop and intake files. Real engine code with a fake Firebase,
fake engine core (thread-manager checks only) and temporary folders. Run from the repository root:
    python audit/evidence/A5zq_checks.py
Needs watchdog. Level: simulated (Linux)."""
import os, sys, tempfile, threading, time, types
from pathlib import Path
sys.path.insert(0, os.getcwd())
import threads as TH
from sync_engine import (inventory as INV, journal as JR, replay as RP, catch_up as CU, watcher as W,
                         sync_ops as SO, pending as PD, pending_resume as PR, run_state as RS,
                         stop_status as SS, stream_bridge as SB, infra_stream as IS, state as ST)

TMP = Path(tempfile.mkdtemp())
for m in (INV, JR, CU, W):
    m.SERVER_DIR = TMP / "Server"
PD.PENDING_PATH, RS.RUN_STATE_PATH = TMP / "pending_work.json", TMP / "run_state.json"
SS.STATUS_PATH, SS.FORCE_FLAG_PATH = TMP / "stop_status.json", TMP / "force_stop.flag"

CLOUD = {}                                   # what was written to the fake Firebase
def fb_set(path, value): CLOUD[path] = value
INV._fb_set = JR._fb_set = fb_set
INV._fb_delete = lambda path: CLOUD.pop(path, None)
INV._fb_get = lambda path: None


def project(name):
    d = TMP / "Server" / name
    d.mkdir(parents=True, exist_ok=True)
    return d


def tracked(proj, name, parent="root", kind="files"):
    return bool(INV.find_uuid_by_name(proj, kind, parent, name))


print("1. registered-device list not known yet (Firebase slow or unreachable at start)")
d = project("p1")
(d / "report.bin").write_bytes(b"x" * 1000)
ST.LIVE_STATE["registered"] = []
desk = PD.DESK
desk.add("upload:p1:k", "upload", "p1", path=str(d / "report.bin"), parent_uuid="root", path_key="k")
submitted = []
SO.SYNC_DISPATCH_POOL.submit = lambda *a: submitted.append(a) or True
print("   resume:", PR.resume_pending(wait_registered_s=0))
print("   uploads started:", len(submitted), "| now tracked as synced:", tracked("p1", "report.bin"),
      "| pending entry left:", desk.count())
ST.LIVE_STATE["registered"] = ["A", "B"]
print("   next start, list known:", PR.resume_pending(wait_registered_s=0), "| uploads started:", len(submitted))
(d / "new.bin").write_bytes(b"y" * 1000)
ST.LIVE_STATE["registered"] = []
r = CU.run_catch_up("p1", threading.Event(), mode="all")
ST.LIVE_STATE["registered"] = ["A", "B"]
r2 = CU.run_catch_up("p1", threading.Event(), mode="all")
print("   start-up scan: complete =", r["complete"], "| uploads started:", len(submitted),
      "| scan with list known finds:", r2["dispatched"])
desk.clear()

print("5. names the watcher and the start-up scan never send")
watcher = W._ProjectWatcher("p5", threading.Event())
for rel in ("model.checkpoint.pt", "my.inventory_cache.csv", "model.pt"):
    print(f"   file   {rel:25s} ignored by watcher and scan: {watcher._is_hidden(project('p5') / rel)}")
print("   folder run.checkpoints          not entered by the scan:",
      watcher._is_hidden(project("p5") / "run.checkpoints"), "| a file inside it, live watcher ignores:",
      watcher._is_hidden(project("p5") / "run.checkpoints" / "weights.bin"))
d = project("p5")
(d / "model.checkpoint.pt").write_bytes(b"1")
(d / "model.pt").write_bytes(b"1")
r = CU.run_catch_up("p5", threading.Event(), mode="all")
print("   scan of both files: examined", r["examined"], "of 2, dispatched", r["dispatched"])

print("6. delete event for a file in a folder the inventory does not know (for example a renamed folder)")
d = project("p6")
(d / "renamed").mkdir()
CLOUD.clear()
W._ProjectWatcher("p6", threading.Event())._handle_delete(d / "renamed" / "old.txt")
print("   remote inventory writes:", sum("/inventory/folders/" in k for k in CLOUD),
      "| journal entries:", sum("/journal/" in k.lower() for k in CLOUD),
      "| folder now 'tracked', so not sent again:", tracked("p6", "renamed", kind="folders"))

print("7. pending desk after a start with one entry that cannot finish")
PD.PENDING_PATH = TMP / "p7.json"
seed = PD.PendingDesk()
for i in range(2000):
    seed.add(f"e{i}", "download", "p", file_uuid=str(i))
seed.save()
for label, keep in (("0 old entries", 0), ("1 old entry", 1), ("2000 old entries", 2000)):
    seed2 = PD.PendingDesk()
    seed2._persist = True
    PD.PENDING_PATH = TMP / f"p7_{keep}.json"
    for i in range(keep):
        seed2._entries[f"e{i}"] = {"id": f"e{i}", "kind": "download", "project": "p",
                                   "file_uuid": str(i), "added_at": 0.0}
    seed2._write_locked() if keep else None
    live = PD.PendingDesk()
    live.load()
    writes = [0]
    real = live._write_locked
    live._write_locked = lambda: (writes.__setitem__(0, writes[0] + 1), real())[1]
    t = time.perf_counter()
    for i in range(100):
        live.add(f"n{i}", "download", "p", file_uuid="n")
        live.done(f"n{i}")
    print(f"   {label:17s}: 100 new files -> {writes[0]} full rewrites, "
          f"{(time.perf_counter() - t) * 10:.2f} ms per file")

print("8. Firebase listen fails once at start")
calls = []
class Ref:
    def __init__(self, p): self.p = p
    def listen(self, cb):
        calls.append(self.p)
        raise ConnectionError("network down")
SB._fb_ref = IS._fb_ref = Ref
SB.subscribe_project_streams("p8", threading.Event())
IS.start_infrastructure_stream("A")
time.sleep(1)
print("   listen attempts:", len(calls), "for 5 paths | listeners open:", len(ST._active_listeners),
      "| caller saw an error: no")

print("9. journal entry from a device whose clock is 60 s behind (F-038)")
d = project("p9")
now_ms = int(time.time() * 1000)
seen = []
RP.get_device_name = lambda: "C"
RP._apply_journal_entry = lambda p, g, e: seen.append(e["uuid"])
JR.set_checkpoint("p9", f"{now_ms:016d}_aaaaaaaa")             # C applied A's change, then stopped
RP._fb_get = lambda path: {f"{now_ms - 59000:016d}_bbbbbbbb":   # B wrote 1 s later, its clock is slow
                           {"uuid": "del-1", "action": "DELETE", "origin": "B"}}
RP.replay_journal("p9")
print("   entries applied at the next start:", len(seen), "of 1")


class FakeCore:
    """Only for the thread manager: every core call is a no-op unless set here."""
    def __init__(self, **kw):
        self.LIVE_STATE = {"projects": {}}
        self.PROJECT_SYNC_STATE = {}
        self.FLEET_POOL_KEY = "k"
        self.__dict__.update(kw)
    def __getattr__(self, name):
        return lambda *a, **k: None
    resolve_drain = staticmethod(lambda a, b: (1, 0))
    drain_top_level = staticmethod(lambda *a, **k: {"result": "clean"})
    close_top_level_pools = staticmethod(lambda: {})
    pending_count = staticmethod(lambda: 0)
    resolve_catch_up = staticmethod(lambda: "since_last_run")
    run_catch_up = staticmethod(lambda *a, **k: {"complete": True})
    begin_run = staticmethod(RS.begin_run)
    end_run = staticmethod(RS.end_run)


print("2. a project arrives while start-up is still opening the other projects")
inits = []
core = FakeCore()
core.LIVE_STATE["projects"] = {"old": {}}
def subscribe(name, stop):
    inits.append(name)
    core.LIVE_STATE["projects"]["late"] = {}          # the Projects stream delivers it now
core.subscribe_project_streams = subscribe
TH.core = core
m = TH.ServerThreadManager()
m.start("A")
time.sleep(11.5)                                      # one discovery cycle is 10 s
print("   projects known:", sorted(core.LIVE_STATE["projects"]), "| projects opened:", inits)

print("3. stop after that: where does the scan watermark go?")
before = RS.current()
m.stop()
after = RS.current()
print("   'late' was never scanned | watermark moved up to this run's start:",
      after["scan_watermark"] == before["started_at"])
RS.begin_run("A")                                     # next run: a file made before this time is "old"
print("   next start scans only files changed after the run in which 'late' was missed:",
      RS.current()["scan_watermark"] == before["started_at"])

print("4. stop while a replay thread is still busy, then start again")
gate, scans, first = threading.Event(), [], [True]
def replay(name):
    if first and first.pop():
        gate.wait(30)
core = FakeCore(replay_journal=replay,
                run_catch_up=lambda name, stop, **k: scans.append(threading.current_thread()) or {"complete": True})
core.LIVE_STATE["projects"] = {"p": {}}
TH.core = core
m = TH.ServerThreadManager()
m.start("A")
time.sleep(0.2)
old = list(m._threads)
m.stop()
m.start("A")
time.sleep(0.2)
gate.set()
time.sleep(0.5)
print("   scans run in the second run:", len(scans),
      "| one of them by a thread from the stopped run:", any(t in old for t in scans))
m.stop()
print("10. comments and log text against the code")
src = Path("threads.py").read_text(encoding="utf-8")
print("   REPLAY_INTERVAL (comment: journal re-checked every 60 s) used", src.count("REPLAY_INTERVAL") - 1,
      "times after its definition")
lines = []
RP.log.debug = lambda msg, *a, **k: lines.append(msg)
RP._fb_get = lambda path: {f"{int(time.time() * 1000) + 5000:016d}_cccccccc":
                           {"uuid": "plain", "action": "DELETE", "origin": "B"}}
RP.replay_journal("p9")
print("   an ordinary in-order entry is logged as 'would have been wrongly skipped':",
      any("wrongly skipped" in l for l in lines))
sys.stdout.flush()
os._exit(0)
