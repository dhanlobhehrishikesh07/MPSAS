"""A4 experiments on the transfer path: real sync_engine functions, fake Drive and Firebase.
Run from the repository root:  python audit/evidence/A4_transfer.py
Level: simulated."""
import hashlib, os, sys, tempfile, threading, time
from pathlib import Path
sys.path.insert(0, os.getcwd())
from sync_engine import sync_ops as S, apply_ops as A

CS = 256
tmp = Path(tempfile.mkdtemp())

class FakeRef:
    def __init__(self): self.pushed = {}
    def update(self, b): self.pushed.update(b)

def upload(name, chunks, fail=(), edit_after_first=False):
    data = b"".join(bytes([i + 1]) * CS for i in range(chunks))
    path = tmp / name; path.write_bytes(data)
    drive, ref, inv = {}, FakeRef(), {"files": {}}
    def up(_s, blob, cname):
        idx = int(cname.rsplit("_", 1)[1])
        if idx in fail: return None
        drive[f"g{idx}"] = blob
        if edit_after_first and idx == chunks - 1: path.write_bytes(b"Z" * len(data))
        return f"g{idx}"
    S.CHUNK_SIZE = CS; S.get_drive_service = lambda: "svc"; S.drive_upload_chunk = up
    S._next_gsid = lambda p: "0001"; S._fb_ref = lambda _: ref
    S.get_local_inventory = lambda p: inv; S.save_local_inventory = lambda p, i: None
    S.LIVE_STATE["registered"] = ["receiver"]
    S._upload_file_chunks("p", "u-" + name, path, chunks, {"name": name, "size_bytes": len(data), "total_chunks": chunks})
    entry = next((v for k, v in ref.pushed.items() if k.endswith("u-" + name) and "chunks" in v), None)
    meta = next((v for k, v in ref.pushed.items() if "/files/" in k), None)
    return data, drive, entry, meta, inv, path

class Clock:
    """time module for apply_ops only: every sleep costs no real time."""
    def __init__(self): self.t = 0.0
    def time(self): return self.t
    def monotonic(self): return time.monotonic()
    def sleep(self, s): self.t += s

def download(name, drive, entry, meta):
    clock, polls, retried = Clock(), [], []
    staging, final = tmp / (name + ".r.part"), tmp / (name + ".r")
    staging.write_bytes(b"\0" * meta["size_bytes"])
    def down(_s, gid): polls.append(clock.t); return drive.get(gid)
    A.time = clock; A.CHUNK_SIZE = CS; A.get_drive_service = lambda: "svc"; A.drive_download_chunk = down
    A.mark_transfer_server_done = lambda *a: None
    A._quarantine_and_retry_corrupted_file = lambda *a: (retried.append(1), False)[1]
    uid = "u-" + name
    A.PROJECT_SYNC_STATE["p"] = {"transfer": {uid: entry}}
    A._download_file_chunks("p", uid, staging, final, meta["total_chunks"], meta["checksum"], "0001", meta)
    return final.exists(), clock.t, polls, bool(retried)

print("== F-014: half of the chunks fail to upload")
data, drive, entry, meta, inv, path = upload("half.bin", 4, fail={2, 3})
print("published:", entry is not None, "| status:", entry and entry["status"], "| chunks listed:", entry and len(entry["chunks"]), "of", entry and entry["total_chunks"])
print("sender inventory records it as sent:", bool(inv["files"]))
ok, waited, polls, _ = download("half.bin", drive, entry, meta)
print(f"receiver got final file: {ok} | gave up after {waited:.0f} simulated s | download calls: {len(polls)}")

print("== F-014 variants: (chunks, failed) -> published")
for n, f in [(2, {1}), (10, {5, 6, 7, 8, 9}), (10, {4, 5, 6, 7, 8, 9}), (1, {0})]:
    print((n, len(f)), "->", upload(f"v{n}-{len(f)}.bin", n, fail=f)[2] is not None)

print("== F-026: file changes while it is uploading")
data, drive, entry, meta, inv, path = upload("edit.bin", 4, edit_after_first=True)
sent = b"".join(drive[f"g{i}"] for i in range(4))
print("published checksum matches the chunks sent:", hashlib.sha256(sent).hexdigest() == meta["checksum"])
ok, waited, polls, retried = download("edit.bin", drive, entry, meta)
print(f"receiver got final file: {ok} | corruption retry requested: {retried}")

print("== F-020: one chunk missing from Drive (404)")
data, drive, entry, meta, inv, path = upload("gone.bin", 2)
del drive["g1"]
ok, waited, polls, _ = download("gone.bin", drive, entry, meta)
calls = len(polls) - 1
print(f"calls for the missing chunk: {calls} in {waited:.0f} simulated s ({calls / waited:.2f}/s), file: {ok}")

print("== F-011: admission samples after 30 successful send-only uploads")
from sync_engine import state
from sync_engine.gate import Gate
state.LOCAL_GATES.clear(); state.LOCAL_GATES.update({k: Gate(k, 8, 64) for k in ("admission", "bandwidth", "disk_io")})
for n in range(30): upload(f"s{n}.bin", 1)
print("samples:", {k: g.samples_seen for k, g in state.LOCAL_GATES.items()})

print("== F-021: upload where every chunk fails, then services are healthy again")
from sync_engine.pending import DESK
done = []
orig = DESK.done; DESK.done = lambda i: (done.append(i), orig(i))
data, drive, entry, meta, inv, path = upload("fail.bin", 2, fail={0, 1})
print("published:", entry is not None, "| pending entry dropped:", bool(done), "| file still on disk:", path.exists())
