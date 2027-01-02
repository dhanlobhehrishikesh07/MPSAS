"""C1: checks from the full read of the recovery and records files. Real stream-merge, transfer and janitor
code; fake Drive and Firebase. Run from the repository root:  python audit/evidence/A5zp_checks.py
Level: simulated."""
import os, sys
sys.path.insert(0, os.getcwd())
from sync_engine import stream_bridge as S, janitor as J, transfer as T

print("1. transfer snapshot with numbered chunks as a list (how Firebase returns them), then the next chunk")
S._ensure_project_state("p")
S._root_transfer_queue.put(("p", {"u1": {"rev": 3, "chunks": [{"status": "READY"}, {"status": "READY"}]}}))
S._root_transfer_queue.join()
with S.PROJECT_SYNC_LOCK:
    try:
        S._merge_uuid_event("p", "/u1/chunks/2", {"status": "READY"})
        print("   chunk 2 merged")
    except Exception as e:
        print(f"   chunk 2 lost: {type(e).__name__}: {e}")
full = {"chunks": [{"status": "READY"}] * 3, "status": "UPLOAD_COMPLETE"}     # the sender's last write has no rev
S._root_transfer_queue.put(("p", {"u1": full}))
S._root_transfer_queue.join()
print("   chunks known after a later root event with all three:",
      len(S.PROJECT_SYNC_STATE["p"]["transfer"]["u1"]["chunks"]))


class FakeDB(dict):
    """Flat fake of the database: writing a child creates its parents, as Firebase does."""
    def set(self, path, value):
        parts = path.split("/")[3:]                 # drop ProjectSync/<project>/transfer
        node = self
        for k in parts[:-1]:
            node = node.setdefault(k, {})
        node[parts[-1]] = value


db = FakeDB()
removed, drive_deleted = [], []
J._fb_set = db.set
J._fb_delete = lambda path: (removed.append(path.split("/")[-1]), db.pop(path.split("/")[-1], None))
J.get_device_name = T.get_device_name = lambda: "A"
J.LIVE_STATE["registered"] = ["A", "B"]
J.drive_delete_file = lambda s, g: drive_deleted.append(g)
now = J._now_ts()
done = {"status": "UPLOAD_COMPLETE", "sender": "A", "started_at": now - 3600,
        "sync_progress": {"B": "COMPLETED"}, "chunks": [{"gdrive_id": "g0"}, {"gdrive_id": "g1"}]}

print("2. all receivers done, but no Drive connection at clean-up time")
db["u2"] = dict(done)
J.get_drive_service = lambda: None
J._janitor_process_entry("p", "u2", db["u2"], None)
print("   record removed:", "u2" in removed, "| Drive chunks deleted:", len(drive_deleted), "of 2")

print("3. an upload abandoned by its sender")
db["u3"] = {"status": "IN_PROGRESS", "sender": "A", "started_at": now - 3600,
            "chunks": {"0": {"gdrive_id": "g9"}}}
J.get_drive_service = lambda: "svc"
for _ in range(3):
    if "u3" in db:
        J._janitor_process_entry("p", "u3", db["u3"], None)
print("   status:", db.get("u3", {}).get("status"), "| record removed:", "u3" in removed,
      "| its chunk deleted:", "g9" in drive_deleted)

print("4. a receiver confirms after the record was already removed")
T._fb_set = db.set
T.mark_transfer_server_done("p", "u4", "C")
J._janitor_process_entry("p", "u4", db["u4"], None)
print("   leftover record:", db.get("u4"), "| removed by clean-up:", "u4" in removed)
sys.stdout.flush()
os._exit(0)
