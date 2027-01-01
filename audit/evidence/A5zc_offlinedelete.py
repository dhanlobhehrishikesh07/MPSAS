"""A5 part 28: a file deleted while the engine is off. Real catch_up and reconciliation and downloader;
fake Drive and Firebase; temp folder. Run from the repository root:
python audit/evidence/A5zc_offlinedelete.py   (level: simulated; Linux; no real services)"""
import hashlib, os, sys, tempfile, threading
from pathlib import Path
sys.path.insert(0, os.getcwd())
from sync_engine import watcher as W, inventory as I, apply_ops as A, reconciliation as R, catch_up as C

tmp = Path(tempfile.mkdtemp()); (tmp / "p").mkdir()
data = b"version-1"; digest = hashlib.sha256(data).hexdigest()
meta = {"name": "doc.txt", "parent_id": "root", "size_bytes": len(data), "checksum": digest, "total_chunks": 1}
inv = {"folders": {}, "files": {"u1": dict(meta)}}     # tracked before the stop; remote agrees
I.SERVER_DIR = W.SERVER_DIR = C.SERVER_DIR = tmp
for m in (I, A, R, C):
    if hasattr(m, "get_local_inventory"): m.get_local_inventory = lambda p: inv
A.save_local_inventory = lambda p, i: None
R._fb_get = C._fb_get = lambda path: {"files": {"u1": meta}}
R._next_gsid = lambda p: "9999999999999999_x"
A.get_drive_service = lambda: "svc"; A.drive_download_chunk = lambda s, g: data
A.mark_transfer_server_done = lambda *a: None
A.PROJECT_SYNC_STATE["p"] = {"transfer": {"u1": {"chunks": {"0": {"status": "READY", "gdrive_id": "g0", "hash": digest}}}}}
A.DOWNLOAD_POOL.submit = lambda fn, *a: (fn(*a), True)[1]
sent = []
W.sync_delete = lambda p, u: sent.append(("delete", u))
target = tmp / "p" / "doc.txt"                          # the user deleted it while the app was off
for mode in ("since_last_run", "all"):
    rep = C.run_catch_up("p", threading.Event(), since=0.0, mode=mode)
    print(f"catch-up {mode}: complete={rep['complete']} dispatched={rep['dispatched']} deletes sent={sent}")
print("file present before reconciliation:", target.exists())
R.run_reconciliation("p")
print("file present after reconciliation:", target.exists(), "| deletes sent:", sent)
