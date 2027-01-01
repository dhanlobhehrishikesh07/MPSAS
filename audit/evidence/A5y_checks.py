"""A5 part 25: Section 7F guide against the shipped pools. Drive, Firebase and disk writes are faked.
Run from the repository root: python audit/evidence/A5y_checks.py"""
import os, pathlib, sys, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))
import sync_engine.apply_ops as ap
import sync_engine.state as state
import sync_engine.sync_ops as so
from sync_engine.config import is_huge_payload

HUGE = 100
assert is_huge_payload(HUGE) and not is_huge_payload(1)

print("1. Uploads: large and small files share SYNC_DISPATCH_POOL")
release, started = threading.Event(), []


def fake_upload(service, data, name):
    started.append(name)
    release.wait(30)
    return None


so.get_drive_service = lambda: object()
so._read_chunk_with_backoff = lambda path, i: (b"x", 1.0)
so.drive_upload_chunk = fake_upload
so.report_chunk_result = lambda *a: None
for limit in (2, 3):
    release.clear()
    started.clear()
    state.resize_sync_dispatch_pool(limit)
    state.resize_transfer_semaphore(4)
    state.resize_large_payload_semaphore(2)
    for uid, n in (("big1", HUGE), ("big2", HUGE), ("small", 1)):
        state.SYNC_DISPATCH_POOL.submit(so._upload_file_chunks, "p", uid,
                                        pathlib.Path(uid), n, {}, uid)
    time.sleep(1.0)
    print(f"   dispatch limit {limit}: small chunk started={'small_0' in started}, "
          f"small-pool workers busy={state.TRANSFER_SEMAPHORE.active_count}, "
          f"dispatch queued={state.SYNC_DISPATCH_POOL.queued_count}")
    so.transfer_control.ABORT.set()      # let the files end without publishing
    release.set()
    assert state.SYNC_DISPATCH_POOL.wait_idle(20)
    so.transfer_control.ABORT.clear()

print("2. Downloads: large and small files share DOWNLOAD_CHUNK_POOL")
order = []


def fake_download(service, g_id):
    time.sleep(0.02)
    order.append(g_id)
    return b"x"


ap.get_drive_service = lambda: object()
ap.drive_download_chunk = fake_download
ap.report_chunk_result = lambda *a: None
ap._write_chunk_with_backoff = lambda *a: True
h = ap.hashlib.sha256(b"x").hexdigest()
entries = {uid: {"chunks": {str(i): {"status": "READY", "gdrive_id": f"{uid}_{i}", "hash": h}
                            for i in range(n)}}
           for uid, n in (("big", HUGE), ("small", 1))}
ap.PROJECT_SYNC_STATE["p"] = {"transfer": entries}
ap.resize_download_chunk_pool(2)
for uid, n in (("big", HUGE), ("small", 1)):
    threading.Thread(target=ap._download_file_chunks, daemon=True,
                     args=("p", uid, pathlib.Path(uid + ".part"), pathlib.Path(uid), n, h, "1")).start()
    time.sleep(0.1)
while "small_0" not in order:
    time.sleep(0.01)
print(f"   small file's only chunk was fetched number {order.index('small_0') + 1} of {HUGE + 1}")
sys.stdout.flush()
os._exit(0)
