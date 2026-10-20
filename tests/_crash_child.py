"""
tests/_crash_child.py  (NOT a test: the child process of test_crash_recovery_process.py)

Runs ONE phase of an engine "life" against a COPY of the code tree, so the
project folder, the local inventory and the run-state file are all real files
in a temp directory that survives the process being killed. Google Drive and
Firebase are replaced by file-backed fakes in the same temp directory, so what
the "cloud" holds also survives the kill.

    python _crash_child.py <phase> <workdir> <flush>

    phase  start    arm the run marker, create files, upload them through the
                    watcher's own handler, print @@READY_TO_KILL, then wait to be killed
           recover  start again, run the catch-up scan (recovery mode when the
                    marker says the last run did not stop cleanly), wait for the
                    uploads, stop cleanly (end_run)
           clean    same as recover (used for the clean-stop-then-start check)
    flush  lag      the local inventory is never flushed to disk, which reproduces the
                    window in which a kill lands inside the inventory's timer
                    debounce (real code: written every 2 s) deterministically
           real     the real inventory flusher is left alone
"""
import hashlib
import json
import os
import sys
import threading
import time
from pathlib import Path

CODE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(CODE))
sys.path.insert(0, str(CODE / "tests"))

phase, WORK, FLUSH = sys.argv[1], Path(sys.argv[2]), sys.argv[3]
PROJECT = "CrashProj"
N_FILES = 8
CHUNK = 256

import test_pool_resize_real_concurrency as H                        # noqa: E402
from sync_engine import (state, sync_ops, watcher, catch_up, inventory, run_state)   # noqa: E402
from sync_engine.config import SERVER_DIR                            # noqa: E402

DRIVE = WORK / "drive"
REMOTE = WORK / "remote_inv.json"
JOURNAL = WORK / "firebase.jsonl"
DRIVE.mkdir(exist_ok=True)
_lock = threading.Lock()
_published = [0]
_chunks = [0]
DELAY = [0.2 if phase == "start" else 0.005]


def say(*a):
    print("@@" + " ".join(str(x) for x in a), flush=True)


def _load():
    if REMOTE.exists():
        return json.loads(REMOTE.read_text(encoding="utf-8"))
    return {"files": {}, "folders": {}, "transfer": {}}


class _FileFb:
    """Stands in for sync_ops._fb_ref(path): one update() is ONE atomic write of
    the whole remote state, like Firebase's multi-path update."""

    def update(self, payload):
        with _lock:
            remote = _load()
            names = []
            for path, val in payload.items():
                parts = path.strip("/").split("/")
                if "inventory" in parts and "files" in parts:
                    remote["files"][parts[-1]] = val
                    names.append(val["name"])
                elif "inventory" in parts and "folders" in parts:
                    remote["folders"][parts[-1]] = val
                elif "transfer" in parts:
                    remote["transfer"][parts[-1]] = val
                elif "journal" in parts:
                    with open(JOURNAL, "a", encoding="utf-8") as j:
                        j.write(json.dumps({"gsid": parts[-1], "entry": val}) + "\n")
            tmp = REMOTE.with_name("remote_inv.json.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(remote, f)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, REMOTE)
            for n in names:
                _published[0] += 1
                say("PUBLISHED", n)

    def set(self, *a, **k):
        pass


def _upload_chunk(service, data, name):
    time.sleep(DELAY[0])
    gid = f"gd-{name}"
    tmp = DRIVE / (gid + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, DRIVE / gid)
    _chunks[0] += 1
    return gid


def setup():
    H._fresh_gates()
    H._patch_fleet()
    sync_ops.CHUNK_SIZE = CHUNK
    sync_ops.get_drive_service = lambda: "fake-drive"
    sync_ops.drive_upload_chunk = _upload_chunk
    sync_ops._fb_ref = lambda path: _FileFb()
    watcher.gate_before_dispatch = lambda p: None
    catch_up._fb_get = lambda path: _load()
    state.LIVE_STATE["registered"] = ["dev-A", "dev-B"]
    sync_ops.get_device_name = lambda: "dev-A"
    state.resize_sync_dispatch_pool(2)
    state.resize_transfer_semaphore(2)
    if FLUSH == "lag":
        inventory._flush_one = lambda project: None      # the kill lands before the debounce flush


def _sources():
    proj = SERVER_DIR / PROJECT
    return proj, [proj / f"f{i}.bin" for i in range(N_FILES - 1)] + [proj / "sub" / "s.bin"]


def phase_start():
    setup()
    info = run_state.begin_run("dev-A")
    say("BEGIN", json.dumps(info))
    proj, files = _sources()
    (proj / "sub").mkdir(parents=True, exist_ok=True)
    for i, p in enumerate(files):                         # created AFTER the marker was armed
        p.write_bytes(bytes([65 + i]) * (CHUNK * 4))
    w = watcher._ProjectWatcher(PROJECT, threading.Event())
    w._trigger_sync(proj / "sub")                         # the OS reports a new folder BEFORE the files in it
    for p in files:                                       # then the file events
        w._trigger_sync(p)
    while True:                                           # wait until the kill is "interesting"
        if _published[0] >= 3 and state.SYNC_DISPATCH_POOL.active_count + state.SYNC_DISPATCH_POOL.queued_count > 0:
            say("READY_TO_KILL", _published[0], _chunks[0])
            break
        if state.SYNC_DISPATCH_POOL.active_count == 0 and state.SYNC_DISPATCH_POOL.queued_count == 0:
            say("TOO_LATE", _published[0])
            break
        time.sleep(0.002)
    time.sleep(120)                                       # the parent kills us here


def phase_recover():
    setup()
    info = run_state.begin_run("dev-A")
    say("BEGIN", json.dumps(info))
    rep = catch_up.run_catch_up(PROJECT, threading.Event(), since=info["scan_since"],
                                mode="since_last_run", recovery=info["unclean"])
    assert state.SYNC_DISPATCH_POOL.wait_idle(60)
    time.sleep(0.2)
    inventory.flush_inventory_now(PROJECT)
    run_state.end_run(rep["complete"])
    say("RESULT", json.dumps(rep))


if __name__ == "__main__":
    {"start": phase_start, "recover": phase_recover, "clean": phase_recover}[phase]()
