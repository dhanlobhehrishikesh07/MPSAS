"""A5 part 27: a file that is still being written, sent by the real watcher and upload code.
Drive, Firebase, device list and inventory are faked; chunk size is made small.
Run from the repository root: python audit/evidence/A5zb_checks.py"""
import hashlib, pathlib, sys, tempfile, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))
import sync_engine.readiness as rd
import sync_engine.state as state
import sync_engine.sync_ops as so
import sync_engine.watcher as wa

CHUNK = 1024
rd.CHUNK_SIZE = so.CHUNK_SIZE = CHUNK
inv, pushes = {"files": {}, "folders": {}}, []


class Ref:
    def update(self, bundle):
        pushes.append(bundle)


so.get_drive_service = lambda: object()
so.drive_upload_chunk = lambda s, data, name: "g-" + name
so.report_chunk_result = lambda *a: None
so.record_file_completed = lambda **k: None
so._fb_ref = lambda p: Ref()
so._next_gsid = lambda p: f"gs{len(pushes)}"
so.get_device_name = lambda: "sender"
so.get_local_inventory = lambda p: inv
so.save_local_inventory = lambda p, i: None
so.DESK.add = so.DESK.done = lambda *a, **k: None
wa.find_uuid_by_name = lambda p, kind, parent, name: next(
    (u for u, m in inv[kind].items() if m["name"] == name and m["parent_id"] == parent), None)
state.LIVE_STATE["registered"] = ["receiver"]


def run(label, chunks, pause, upload_seconds=0.0):
    """A writer stores half of the file, pauses, then stores the rest."""
    inv["files"].clear()
    so.drive_upload_chunk = lambda s, data, name: time.sleep(upload_seconds) or "g-" + name
    pushes.clear()
    with tempfile.TemporaryDirectory() as tmp:
        wa.SERVER_DIR = pathlib.Path(tmp)
        (wa.SERVER_DIR / "p").mkdir()
        stop = threading.Event()
        wa.start_project_watcher("p", stop)
        time.sleep(0.5)
        path = wa.SERVER_DIR / "p" / "slow.bin"
        half = b"A" * (CHUNK * chunks // 2)
        with open(path, "wb") as f:
            f.write(half)
            f.flush()
            time.sleep(pause)
            f.write(half)
        time.sleep(3 + upload_seconds)
        final = path.read_bytes()
        metas = [v for b in pushes for k, v in b.items() if "/files/" in k]
        print(f"{label}: final size {len(final)}, published {len(metas)} time(s), "
              f"sizes {[m['size_bytes'] for m in metas]}, "
              f"checksum matches the first half: "
              f"{[m['checksum'] == hashlib.sha256(half).hexdigest() for m in metas]}, the final file: "
              f"{[m['checksum'] == hashlib.sha256(final).hexdigest() for m in metas]}")
        for b in pushes:
            for k, v in b.items():
                if "/files/" not in k and "chunks" in v:
                    print(f"   transfer entry: status {v['status']}, chunks {len(v['chunks'])}/{v['total_chunks']}")
        wa.stop_project_watchers()
        time.sleep(1.5)


run("small file (2 chunks), 2 s pause", 2, 2.0)
run("large file (8 chunks), 2 s pause", 8, 2.0)
run("small file, upload takes longer than the pause", 2, 2.0, upload_seconds=4.0)

print("\nThe gate runs on the watcher's one event thread")
times = {}
so_create = wa.sync_create_file
wa.sync_create_file = lambda project, path, parent, path_key=None: (
    times.setdefault(path.name, time.monotonic()))   # mark stays, as while a real upload runs
with tempfile.TemporaryDirectory() as tmp:
    wa.SERVER_DIR = pathlib.Path(tmp)
    (wa.SERVER_DIR / "p").mkdir()
    stop = threading.Event()
    wa.start_project_watcher("p", stop)
    time.sleep(0.5)
    t0 = time.monotonic()
    for i in range(10):
        (wa.SERVER_DIR / "p" / f"big{i}.bin").write_bytes(b"x" * CHUNK * 4)
    (wa.SERVER_DIR / "p" / "small.bin").write_bytes(b"x")
    while "small.bin" not in times and time.monotonic() - t0 < 30:
        time.sleep(0.05)
    print(f"1 small file written after 10 finished large files was dispatched after "
          f"{times['small.bin'] - t0:.1f} s")
    wa.stop_project_watchers()
    time.sleep(1.5)
