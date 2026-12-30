"""A5 part 2 experiments: real watcher, reconciliation and downloader; fake Drive and Firebase; temp folder.
Run from the repository root:  python audit/evidence/A5b_sync.py
Level: simulated (Linux file events; no real Windows, Drive or Firebase)."""
import hashlib, os, sys, tempfile, threading, time
from pathlib import Path
sys.path.insert(0, os.getcwd())
from sync_engine import watcher as W, inventory as I, apply_ops as A, reconciliation as R

tmp = Path(tempfile.mkdtemp()); proj = tmp / "p"; proj.mkdir()
inv = {"folders": {}, "files": {"u1": {"name": "doc.txt", "parent_id": "root"}}}
(proj / "doc.txt").write_bytes(b"version-1")

print("== F-033 / F-034: what the running watcher sends")
W.SERVER_DIR = tmp
W.find_uuid_by_name = lambda p, t, parent, name: next(
    (u for u, m in inv[t].items() if m["name"] == name and m["parent_id"] == parent), None)
sent = []
W.sync_create_file = lambda p, path, parent, path_key=None: sent.append(("create", path.name))
W.sync_delete = lambda p, u: sent.append(("delete", u))
W.gate_before_dispatch = lambda p: None
stop = threading.Event(); w = W._ProjectWatcher("p", stop)
t = threading.Thread(target=w.run, daemon=True); t.start(); time.sleep(1)
(proj / "doc.txt").write_bytes(b"version-2 edited by the user"); time.sleep(2)
print("tracked file edited    -> sent:", sent)
(proj / "doc.txt").rename(proj / "renamed.txt"); time.sleep(2)
print("tracked file renamed   -> sent:", sent)
(proj / "new.txt").write_bytes(b"x"); time.sleep(2)
print("control: new file      -> sent:", sent)
stop.set(); t.join(5)
(proj / "renamed.txt").rename(proj / "doc.txt")

print("== F-035: reconciliation meets a locally edited file")
original = b"version-1"; digest = hashlib.sha256(original).hexdigest()
meta = {"name": "doc.txt", "parent_id": "root", "size_bytes": len(original),
        "checksum": digest, "total_chunks": 1}
I.SERVER_DIR = tmp
I.get_local_inventory = A.get_local_inventory = R.get_local_inventory = lambda p: inv
A.save_local_inventory = lambda p, i: None
R._fb_get = lambda path: {"files": {"u1": meta}}
R._next_gsid = lambda p: "9999999999999999_x"
A.get_drive_service = lambda: "svc"; A.drive_download_chunk = lambda s, g: original
A.mark_transfer_server_done = lambda *a: None
A.PROJECT_SYNC_STATE["p"] = {"transfer": {"u1": {"chunks": {"0": {
    "status": "READY", "gdrive_id": "g0", "hash": digest}}}}}
A.DOWNLOAD_POOL.submit = lambda fn, *a: (fn(*a), True)[1]
(proj / "doc.txt").write_bytes(b"version-2 edited by the user")
R.run_reconciliation("p")
print("content after reconciliation:", (proj / "doc.txt").read_bytes())
print("copy of the edited text kept anywhere:",
      any(b"version-2" in f.read_bytes() for f in tmp.rglob("*") if f.is_file()))
