"""A5 part 27: after the half-written upload of F-153, the sender's own reconciliation pass.
Real watcher, upload, reconciliation and download code; Drive, Firebase and inventory are faked.
Run from the repository root: python audit/evidence/A5zb_sender.py"""
import pathlib, sys, tempfile, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))
from sync_engine import (apply_ops as A, inventory as I, readiness as rd, reconciliation as R,
                         state, sync_ops as so, watcher as wa)

rd.CHUNK_SIZE = so.CHUNK_SIZE = A.CHUNK_SIZE = 1024
tmp = pathlib.Path(tempfile.mkdtemp())
(tmp / "p").mkdir()
inv, pushes, drive = {"files": {}, "folders": {}}, [], {}


class Ref:
    def update(self, bundle):
        pushes.append(bundle)


so.get_drive_service = A.get_drive_service = lambda: "svc"
so.drive_upload_chunk = lambda s, data, name: drive.setdefault(name, data) and name
A.drive_download_chunk = lambda s, g: drive[g]
so.report_chunk_result = A.report_chunk_result = lambda *a: None
so.record_file_completed = lambda **k: None
so._fb_ref = lambda p: Ref()
so._next_gsid = lambda p: "1000_a"
R._next_gsid = lambda p: "9999999999999999_x"
so.get_device_name = lambda: "sender"
so.DESK.add = so.DESK.done = lambda *a, **k: None
I.SERVER_DIR = wa.SERVER_DIR = tmp
I.get_local_inventory = so.get_local_inventory = A.get_local_inventory = R.get_local_inventory = lambda p: inv
so.save_local_inventory = A.save_local_inventory = lambda p, i: None
A.mark_transfer_server_done = lambda *a: None
wa.find_uuid_by_name = lambda *a: None
state.LIVE_STATE["registered"] = ["receiver"]

stop = threading.Event()
wa.start_project_watcher("p", stop)
time.sleep(0.5)
path, half = tmp / "p" / "doc.bin", b"A" * 1024
with open(path, "wb") as f:
    f.write(half)
    f.flush()
    time.sleep(2)
    f.write(b"B" * 1024)
time.sleep(2)
wa.stop_project_watchers()
time.sleep(1.5)

(uid, meta), = [(k.rsplit("/", 1)[1], v) for k, v in pushes[0].items() if "/files/" in k]
entry = next(v for k, v in pushes[0].items() if "/files/" not in k and "chunks" in v)
A.PROJECT_SYNC_STATE["p"] = {"transfer": {uid: {"chunks": entry["chunks"]}}}
A.DOWNLOAD_POOL.submit = lambda fn, *a: (fn(*a), True)[1]
R._fb_get = lambda p: {"files": {uid: meta}}
print(f"sender's file before reconciliation: {len(path.read_bytes())} bytes")
R.run_reconciliation("p")
print(f"sender's file after reconciliation: {len(path.read_bytes())} bytes, "
      f"equals the half copy: {path.read_bytes() == half}")
print("second half kept anywhere under the project folder:",
      any(b"B" in f.read_bytes() for f in tmp.rglob("*") if f.is_file()))
