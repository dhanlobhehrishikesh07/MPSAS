"""A5 part 3 experiments: real inventory, replay, reconciliation, catch-up and downloader; fake Drive and
Firebase; temporary folder. The half-written cache is made by cutting the file, not by killing a process.
Run from the repository root:  python audit/evidence/A5c_checks.py
Level: simulated."""
import hashlib, json, os, sys, tempfile, threading
from pathlib import Path
sys.path.insert(0, os.getcwd())
from sync_engine import inventory as I, apply_ops as A, reconciliation as R, catch_up as C, watcher as W, replay as P

tmp = Path(tempfile.mkdtemp()); proj = tmp / "p"; (proj / "sub").mkdir(parents=True)
for m in (I, C, W):
    m.SERVER_DIR = tmp
data = b"version-1"; digest = hashlib.sha256(data).hexdigest()
(proj / "sub" / "doc.txt").write_bytes(data)
folder = {"name": "sub", "parent_id": "root"}
meta = {"name": "doc.txt", "parent_id": "d1", "size_bytes": len(data), "checksum": digest, "total_chunks": 1}
remote = {"folders": {"d1": folder}, "files": {"u1": meta}}

CONTROL = "--control" in sys.argv                 # same run with an undamaged cache
print("== F-041: half-written inventory cache" if not CONTROL else "== F-041 control: undamaged cache")
I.save_local_inventory("p", {"folders": {"d1": folder}, "files": {"u1": meta}})
I.flush_inventory_now("p")
cache = I.local_inventory_path("p")
if not CONTROL:
    cache.write_text(cache.read_text()[:40])      # what an interrupted write_text can leave
I._inventory_ram.clear(); I._name_index.clear()   # next start
inv = I.get_local_inventory("p")
print("records loaded after restart:", len(inv["files"]) + len(inv["folders"]))

R._fb_get = C._fb_get = lambda path: remote
R._next_gsid = lambda p: "9999999999999999_x"
A.RETRY_WAIT_SECONDS = 0
A.get_drive_service = lambda: "svc"; A.drive_download_chunk = lambda s, g: data
A.mark_transfer_server_done = lambda *a: None
A.PROJECT_SYNC_STATE["p"] = {"transfer": {"u1": {"chunks": {"0": {
    "status": "READY", "gdrive_id": "g0", "hash": digest}}}}}
A.DOWNLOAD_POOL.submit = lambda fn, *a: (fn(*a), True)[1]
sent = []
W._ProjectWatcher._trigger_sync = lambda self, path: sent.append(path.relative_to(proj).as_posix())
C.run_recovery_reconciliation("p")                # order used by threads.py after an unclean stop
C.run_catch_up("p", threading.Event(), since=0, recovery=True)
files = sorted(f.relative_to(proj).as_posix() for f in proj.rglob("*") if f.is_file() and not f.name.startswith("."))
print("files on disk after recovery:", files)
print("sent to other devices:", sent)

print("== F-037: a journal entry that fails once")
journal = {"0001": {"action": "DELETE", "uuid": "a", "origin": "other", "meta": {}},
           "0002": {"action": "DELETE", "uuid": "b", "origin": "other", "meta": {}}}
state = {"cp": ""}; tried = []
def apply(p, gsid, entry):
    tried.append(gsid)
    if gsid == "0001" and tried.count("0001") == 1:
        raise OSError("file in use")
P._apply_journal_entry = apply
P._fb_get = lambda path: journal
P.get_checkpoint = lambda p: state["cp"]; P.set_checkpoint = lambda p, g: state.update(cp=g)
P.get_last_applied_gsid = lambda k: ""; P.set_last_applied_gsid = lambda *a: None
P.get_device_name = lambda: "me"
P.replay_journal("p"); P.replay_journal("p")
print("checkpoint:", state["cp"], "| times the failed entry was tried:", tried.count("0001"))

print("== F-042: device name typed in the window differs from the engine's own name")
from sync_engine import janitor as J, transfer as T, firebase_client as F
F._DEVICE_NAME = "host_MPSAS"                      # what get_device_name() returns
registered = ["host_MPSAS", "OtherPC", "Office PC"]   # "Office PC": typed for this same computer
T.LIVE_STATE["registered"] = J.LIVE_STATE["registered"] = registered
written = {}
T._fb_set = lambda path, value: written.update({path: value})
T.init_transfer_entry("p", "u9", 1, "f.txt", 1, "0001")
entry = written["ProjectSync/p/transfer/u9"]
entry["status"] = "UPLOAD_COMPLETE"
entry["sync_progress"]["OtherPC"] = "COMPLETED"    # the only real receiver has finished
deleted = []
J._fb_delete = lambda path: deleted.append(path)
J._fb_set = lambda *a: None
J._janitor_process_entry("p", "u9", entry, None)
print("still waited for:", [s for s, v in entry["sync_progress"].items() if v != "COMPLETED"],
      "| transfer entry cleaned up:", bool(deleted))
