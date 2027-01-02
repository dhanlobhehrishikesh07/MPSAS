"""C3: checks from the full read of the send path and services. Real engine code, real Google client
libraries (no network), fake Drive and Firebase, temporary folders. Run from the repository root:
    python audit/evidence/A5zr_checks.py
Needs watchdog, psutil, google-api-python-client, google-auth-oauthlib. Level: simulated (Linux)."""
import datetime, json, os, sys, tempfile, threading, time
from pathlib import Path
sys.path.insert(0, os.getcwd())
from sync_engine import (sync_ops as SO, inventory as INV, watcher as W, drive_client as DC, state as ST,
                         lifecycle as LC, pending as PD, transfer_control as TC)

TMP = Path(tempfile.mkdtemp())
INV.SERVER_DIR = W.SERVER_DIR = TMP / "Server"
PD.PENDING_PATH = TMP / "pending_work.json"
SO.CHUNK_SIZE = 10                                           # small chunks, same code path
SO.report_chunk_result = lambda *a: None
(TMP / "Server" / "p").mkdir(parents=True)
CLOUD, DRIVE = {}, []


class Root:
    def update(self, bundle): CLOUD.update(bundle)
INV._fb_set = lambda path, value: CLOUD.__setitem__(path, value)
INV._fb_delete = lambda path: CLOUD.pop(path, None)
INV._fb_get = lambda path: None
SO.get_drive_service = lambda: "svc"
SO.get_device_name = lambda: "A"
ST.LIVE_STATE["registered"] = ["A", "B"]


def fake_upload(svc, data, name):
    DRIVE.append(name)
    return "g-" + name


def new_file(name, size=30):
    p = TMP / "Server" / "p" / name
    p.write_bytes(b"x" * size)
    return p


def upload(path, uid, chunks=3):
    SO._upload_file_chunks("p", uid, path, chunks, {"name": path.name, "parent_id": "root", "size_bytes": 30},
                           str(path).lower())


print("1. the user deletes a file while it is uploading")
path = new_file("gone.bin")
def delete_during_last_chunk(svc, data, name):
    fake_upload(svc, data, name)
    if len(DRIVE) == 3:
        path.unlink()
        W._ProjectWatcher("p", threading.Event())._handle_delete(path)
    return "g-" + name
SO._fb_ref = lambda p: Root()
SO.drive_upload_chunk = delete_during_last_chunk
upload(path, "u1")
journal = [v["action"] for k, v in CLOUD.items() if "/journal/" in k.lower()]
meta = CLOUD.get("ProjectSync/p/inventory/files/u1", {})
print("   file on disk:", path.exists(), "| journal sent:", journal,
      "| published checksum is that of nothing:", str(meta.get("checksum", "")).startswith("e3b0c442"))

print("2. chunks already on Drive when the upload does not get published")
for label, ref, upl in (
        ("database write fails", lambda p: None, fake_upload),
        ("too many chunks fail", lambda p: Root(), lambda s, d, n: fake_upload(s, d, n) if n.endswith("_0") else None),
        ("engine stop", lambda p: Root(), lambda s, d, n: (TC.ABORT.set(), fake_upload(s, d, n))[1])):
    CLOUD.clear(); DRIVE.clear(); TC.reset()
    SO._fb_ref, SO.drive_upload_chunk = ref, upl
    upload(new_file("f.bin"), "u2")
    print(f"   {label:22s}: chunks on Drive {len([n for n in DRIVE])}, database records naming them "
          f"{sum('transfer' in k.lower() for k in CLOUD)}")
TC.reset()

print("3. stop while one slow chunk holds the only lane (upload side of F-086)")
release, returned = threading.Event(), threading.Event()
SO._fb_ref = lambda p: Root()
SO.drive_upload_chunk = lambda s, d, n: (release.wait(20), "g")[1]
ST.TRANSFER_SEMAPHORE.resize(1)
p = new_file("slow.bin")
def task():
    upload(p, "u3")
    returned.set()
ST.SYNC_DISPATCH_POOL.submit(task)
time.sleep(0.5)
LC.close_top_level_pools()
LC.hard_stage(grace_s=0.5)
reports = LC.close_all_pools(grace_s=0.5)
print("   chunk tasks thrown away:", sum(r["dropped"] for r in reports))
release.set()
print("   upload thread ended within 5 s of the slow chunk finishing:", returned.wait(5))
LC.reopen_pools()
time.sleep(0.3)
print("   after restarting the pools, file workers still stuck:", ST.SYNC_DISPATCH_POOL.active_count)

print("4. Drive client for every chunk (real libraries, valid cached token)")
later = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
good = json.dumps({"token": "t", "refresh_token": "r", "client_id": "c", "client_secret": "s", "expiry": later})
DC.TOKEN_FILE, DC.CLIENT_SECRETS = TMP / "token.json", TMP / "client_secrets.json"
DC.TOKEN_FILE.write_text(good)
DC.CLIENT_SECRETS.write_text("{}")
DC.get_drive_service()                                       # import cost not counted
times = []
for _ in range(30):
    t = time.perf_counter()
    assert DC.get_drive_service() is not None
    times.append((time.perf_counter() - t) * 1000)
print(f"   median time to build one client: {sorted(times)[15]:.1f} ms (1 GB is 103 chunks)")

print("5. token file read while another thread is rewriting it")
from google_auth_oauthlib.flow import InstalledAppFlow
sign_ins = []
def fake_flow(*a, **k):
    sign_ins.append(1)
    raise RuntimeError("browser sign-in would start here")
InstalledAppFlow.from_client_secrets_file = fake_flow
DC.TOKEN_FILE.write_text(good[:40])                          # what a reader sees part-way through write_text
print("   half-written token -> client:", DC.get_drive_service(), "| browser sign-ins started:", len(sign_ins))
src = Path("sync_engine/drive_client.py").read_text(encoding="utf-8")
print("   token written with temp file and replace:", "os.replace" in src, "| a lock around it:", "Lock" in src)
sys.stdout.flush()
os._exit(0)
