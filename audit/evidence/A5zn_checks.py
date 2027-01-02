"""A5 part 39: checks from the full read of apply_ops.py. Real apply, inventory, catch-up and stream-merge
code; fake Drive and Firebase; temporary folders. Run from the repository root:
    python audit/evidence/A5zn_checks.py
Level: simulated."""
import hashlib, os, sys, tempfile, threading
from pathlib import Path
sys.path.insert(0, os.getcwd())
from sync_engine import inventory as I, apply_ops as A, catch_up as C, watcher as W, stream_bridge as S
from sync_engine import config

tmp = Path(tempfile.mkdtemp())
for m in (I, C, W):
    m.SERVER_DIR = tmp
A.mark_transfer_server_done = lambda *a: None
A.get_drive_service = lambda: "svc"
data = b"remote-file"; digest = hashlib.sha256(data).hexdigest()
queued = []
A.DOWNLOAD_POOL.submit = lambda fn, *a: (queued.append((fn, a)), True)[1]


def setup(project, body=data, sha=None, folder=None):
    """One incoming file, its transfer entry READY, download accepted but not yet run."""
    (tmp / project).mkdir()
    folders = {folder: {"name": folder, "parent_id": "root"}} if folder else {}
    if folder:
        (tmp / project / folder).mkdir()
    I.save_local_inventory(project, {"folders": folders, "files": {}})
    A.PROJECT_SYNC_STATE[project] = {"transfer": {"u-" + project: {"chunks": {"0": {
        "status": "READY", "gdrive_id": "g0", "hash": hashlib.sha256(body).hexdigest()}}}}}
    meta = {"name": "doc.txt", "parent_id": folder or "root", "size_bytes": len(body),
            "checksum": sha or hashlib.sha256(body).hexdigest(), "total_chunks": 1}
    queued.clear()
    A._apply_create_file(project, "u-" + project, meta, "0001")
    return "u-" + project, meta


def run_queued():
    fn, args = queued.pop(0)
    fn(*args)


print("1. remote DELETE arrives while the file is still downloading")
uid, _ = setup("p1")
A.drive_download_chunk = lambda s, g: (A._apply_delete("p1", uid, {"recursive": False}), data)[1]
run_queued()
print("   file on disk after the delete:", (tmp / "p1" / "doc.txt").exists(),
      "| still in local inventory:", uid in I.get_local_inventory("p1")["files"])
sent = []
W._ProjectWatcher._trigger_sync = lambda self, path: sent.append(path.name)
C._fb_get = lambda path: {"folders": {}, "files": {}}
A._unmark_receiver_path(tmp / "p1" / "doc.txt")      # the mark is in memory only; a restart starts empty
C.run_catch_up("p1", threading.Event(), since=0, recovery=True)
print("   next start-up scan sends it again:", sent)

print("2. remote folder DELETE arrives while a file inside it is downloading")
uid, _ = setup("p2", folder="sub")
clock = [1_000_000.0]
class _Clock:                                   # simulated time, so the 20 minute limit runs at once
    time = staticmethod(lambda: clock[0])
    monotonic = staticmethod(lambda: clock[0])
    sleep = staticmethod(lambda s: clock.__setitem__(0, clock[0] + s))
real_time, A.time = A.time, _Clock
A.drive_download_chunk = lambda s, g: (A._apply_delete("p2", "sub", {"recursive": True}), data)[1]
run_queued()
A.time = real_time
print(f"   download call ended after {clock[0] - 1_000_000:.0f} simulated s")

print("3. corrupted file, and the pool is closed when the retry is submitted")
uid, _ = setup("p3", sha="0" * 64)
A.drive_download_chunk = lambda s, g: data
pid = f"download:p3:{uid}"
print("   on the pending desk before:", A.DESK.get(pid) is not None)
A.DOWNLOAD_POOL.submit = lambda fn, *a: False        # the engine has started to stop
run_queued()
A.DOWNLOAD_POOL.submit = lambda fn, *a: (queued.append((fn, a)), True)[1]
print("   on the pending desk after the refused retry:", A.DESK.get(pid) is not None)

print("4. the sender removes the transfer node while this device is downloading")
uid, _ = setup("p4")
def fetch_then_delete(s, g):
    with A.PROJECT_SYNC_LOCK:
        S._merge_uuid_event("p4", "/" + uid, None)      # stream event for a deleted node
    return None                                         # this attempt fails, so the loop scans again
A.drive_download_chunk = fetch_then_delete
print("   mirror value type before:", type(A.PROJECT_SYNC_STATE["p4"]["transfer"][uid]).__name__)
try:
    run_queued(); print("   ended without an error")
except Exception as e:
    print(f"   download ended with {type(e).__name__}: {e}")

print("5. a stopped download left a longer staging file, then a shorter version is fetched")
new = b"short"
(tmp / "p5_stage").write_bytes(b"")
(tmp / "p5").mkdir()
(tmp / "p5" / ("doc.txt" + config.STAGING_FILE_SUFFIX)).write_bytes(b"older longer content")
I.save_local_inventory("p5", {"folders": {}, "files": {}})
A.PROJECT_SYNC_STATE["p5"] = {"transfer": {"u5": {"chunks": {"0": {
    "status": "READY", "gdrive_id": "g0", "hash": hashlib.sha256(new).hexdigest()}}}}}
calls = []
A.drive_download_chunk = lambda s, g: (calls.append(g), new)[1]
queued.clear()
A._apply_create_file("p5", "u5", {"name": "doc.txt", "parent_id": "root", "size_bytes": len(new),
                                  "checksum": hashlib.sha256(new).hexdigest(), "total_chunks": 1}, "0001")
while queued:
    run_queued()
print(f"   downloads of the only chunk: {len(calls)} | final content correct:",
      (tmp / "p5" / "doc.txt").read_bytes() == new)

print("6. COPY of a folder (no sender calls copy today)")
(tmp / "p6" / "d").mkdir(parents=True); (tmp / "p6" / "d" / "a.txt").write_text("a")
I.save_local_inventory("p6", {"folders": {"d1": {"name": "d", "parent_id": "root"},
                                          "d2": {"name": "to", "parent_id": "root"}}, "files": {}})
A._apply_copy("p6", "d1", {"new_uuid": "c1", "new_parent_uuid": "d2"})
inv = I.get_local_inventory("p6")
print("   recorded as a file:", "c1" in inv["files"], "| copied on disk:", (tmp / "p6" / "to" / "d").exists())
sys.stdout.flush()
os._exit(0)
