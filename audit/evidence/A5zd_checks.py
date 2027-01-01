"""A5 part 29: claims in functions-list.xlsx that had no register row. Real functions; fake Drive and
Firebase; temp folder. Run from the repository root: python audit/evidence/A5zd_checks.py
(level: simulated; Linux; no real services or second device)"""
import hashlib, os, sys, tempfile
from pathlib import Path
sys.path.insert(0, os.getcwd())
from sync_engine import inventory as I, apply_ops as A, reconciliation as R, janitor as J

tmp = Path(tempfile.mkdtemp()); (tmp / "p").mkdir()
I.SERVER_DIR = tmp
inv = {"files": {}, "folders": {}}
for m in (I, A, R):
    m.get_local_inventory = lambda p: inv
A.save_local_inventory = lambda p, i: None
root = tmp / "p" / "report.txt"                      # unrelated file at the project root
new = b"file from the subfolder"; digest = hashlib.sha256(new).hexdigest()
meta = {"name": "report.txt", "parent_id": "F-missing", "size_bytes": len(new), "checksum": digest, "total_chunks": 1}

print("[1] create with the parent folder record missing")
root.write_bytes(b"ROOT file, unrelated")
A.RETRY_WAIT_SECONDS = 0.2
A.get_drive_service = lambda: "svc"; A.drive_download_chunk = lambda s, g: new
A.mark_transfer_server_done = lambda *a: None
A.PROJECT_SYNC_STATE["p"] = {"transfer": {"u1": {"chunks": {"0": {"status": "READY", "gdrive_id": "g0", "hash": digest}}}}}
A.DOWNLOAD_POOL.submit = lambda fn, *a: (fn(*a), True)[1]
A._apply_create_file("p", "u1", dict(meta), "0000000000000001_a")
print("    root file now holds:", root.read_bytes(), "| folder files:", sorted(x.name for x in (tmp / "p").iterdir()))

print("[2] remote delete with the parent folder record missing")
root.write_bytes(b"ROOT file, unrelated")
inv["files"] = {"u2": dict(meta)}
A._apply_delete("p", "u2", {"recursive": False})
print("    root file still exists:", root.exists())

print("[3] reconciliation cap: 501 remote files, all missing locally")
inv["files"] = {}
remote = {f"u{i:04d}": {"name": f"f{i}", "parent_id": "root"} for i in range(501)}
seen = []
R._fb_get = lambda path: {"files": remote}
R._apply_create_file = lambda p, u, m, g: seen.append(u)   # "recovery" changes nothing here
R._next_gsid = lambda p: "9"
for _ in range(3):
    R._RECONCILE_LAST_RUN.clear(); R.run_reconciliation("p")
print("    3 cycles:", len(seen), "attempts,", len(set(seen)), "different files, u0500 reached:", "u0500" in seen)

print("[4] janitor cap and a late-joining device")
me = "sender"; J.get_device_name = lambda: me
J.LIVE_STATE["registered"] = [me, "old", "late"]
stuck = {f"a{i:04d}": {"status": "UPLOAD_COMPLETE", "sender": me, "started_at": 0,
                       "sync_progress": {"old": "COMPLETED"}} for i in range(500)}
done = {"status": "UPLOAD_COMPLETE", "sender": me, "started_at": 0, "chunks": {},
        "sync_progress": {"old": "COMPLETED", "late": "COMPLETED"}}
data = dict(stuck, z9999=done); deleted = []; pruned = []
J._fb_get = lambda path: data
J._fb_delete = lambda path: deleted.append(path)
J.run_reconciliation = lambda p: None; J._reap_stale_sender_marks = lambda: None
J.get_drive_service = lambda: "svc"; J._prune_journal = lambda p: pruned.append(p)
for _ in range(3):
    J.run_janitor("p")
print("    late joiner blocks cleanup:", not deleted, "| finished entry z9999 cleaned after 3 cycles:", bool(deleted))

print("[5] janitor with an empty transfer index")
pruned.clear(); J._fb_get = lambda path: None
J.run_janitor("p")
print("    journal pruning called:", bool(pruned))
