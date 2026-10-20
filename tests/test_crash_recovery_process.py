"""
tests/test_crash_recovery_process.py
────────────────────────────────────
Task 6C pass condition, with a REAL process kill (not a simulation):

    start the engine slice in a child process, let it upload files through the
    watcher's own handler, SIGKILL it in the middle (on POSIX; TerminateProcess
    on Windows, equally uncatchable), start a NEW process on the same folders,
    and check that every file is in the "cloud" exactly once with the right
    bytes; then a clean stop followed by a start must send nothing extra.

The child (tests/_crash_child.py) runs against a COPY of the code tree in a
temp directory, so the project folder, the local inventory (.inventory_cache.json)
and the run-state file are real files that survive the kill. Drive and Firebase
are file-backed fakes in the same directory.

Two variants:
  lag   the local inventory is never flushed, reproducing deterministically the
        window in which a kill lands inside the inventory's 2-second debounce:
        files already published look untracked. Recovery mode must adopt them
        from the remote inventory instead of sending them a second time.
  real  the real flusher is left alone; whatever it did before the kill, the
        result must be the same.

Run with pytest, or one file on its own:  python tests/test_crash_recovery_process.py
"""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import pytest

CODE = Path(__file__).resolve().parent.parent
N_FILES = 8
CHUNK = 256


def _copy_code(dest: Path) -> Path:
    shutil.copytree(CODE, dest, ignore=shutil.ignore_patterns(
        "__pycache__", "Server", "logs", ".pytest_cache", "*.orig",
        "pending_work.json*", "engine_settings.json*", "engine_run_state.json*"))
    return dest


def _run(code: Path, work: Path, phase: str, flush: str, timeout=120):
    r = subprocess.run([sys.executable, "-u", str(code / "tests" / "_crash_child.py"), phase,
                        str(work), flush], cwd=str(code), capture_output=True, text=True,
                       timeout=timeout)
    lines = [ln[2:] for ln in r.stdout.splitlines() if ln.startswith("@@")]
    return r, lines


def _kill_in_the_middle(code: Path, work: Path, flush: str):
    proc = subprocess.Popen([sys.executable, "-u", str(code / "tests" / "_crash_child.py"), "start",
                             str(work), flush], cwd=str(code), stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True)
    seen, ready = [], threading.Event()

    def reader():
        for ln in proc.stdout:
            if ln.startswith("@@"):
                seen.append(ln[2:].strip())
                if ln.startswith("@@READY_TO_KILL") or ln.startswith("@@TOO_LATE"):
                    ready.set()
        ready.set()
    threading.Thread(target=reader, daemon=True).start()
    assert ready.wait(90), "child never reached the kill point: " + str(seen)
    proc.kill()                                  # SIGKILL: no handler, no atexit, no flush
    proc.wait(30)
    return seen


def _remote(work: Path) -> dict:
    return json.loads((work / "remote_inv.json").read_text(encoding="utf-8"))


def _sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _verify_exactly_once_with_right_bytes(code: Path, work: Path):
    proj = code / "Server" / "CrashProj"
    sources = {p.name: p for p in list(proj.glob("*.bin")) + list((proj / "sub").glob("*.bin"))}
    assert len(sources) == N_FILES
    remote = _remote(work)
    names = sorted(m["name"] for m in remote["files"].values())
    assert names == sorted(sources), f"every file exactly once; remote has {names}"
    assert len(remote["files"]) == N_FILES
    assert sorted(m["name"] for m in remote["folders"].values()) == ["sub"], "one folder, not two"
    for uid, meta in remote["files"].items():
        src = sources[meta["name"]].read_bytes()
        assert meta["checksum"] == _sha(src), f"{meta['name']}: checksum"
        chunks = remote["transfer"][uid]["chunks"]
        data = b"".join((work / "drive" / chunks[str(i)]["gdrive_id"]).read_bytes()
                        for i in range(len(chunks)))
        assert data == src, f"{meta['name']}: the bytes in the cloud are the file's bytes"


@pytest.mark.parametrize("flush", ["lag", "real"])
def test_kill_mid_upload_then_restart_sends_every_file_exactly_once(flush):
    tmp = Path(tempfile.mkdtemp(prefix="mpsas_crash_"))
    try:
        code = _copy_code(tmp / "code")
        work = tmp / "work"
        work.mkdir()

        seen = _kill_in_the_middle(code, work, flush)
        assert any(s.startswith("READY_TO_KILL") for s in seen), f"the kill must land mid-upload: {seen}"
        state_file = code / "engine_run_state.json"
        assert json.loads(state_file.read_text())["running"] is True, "the marker still says running"
        published_before = len(_remote(work)["files"])
        assert 3 <= published_before < N_FILES, \
            f"a real crash: some files published ({published_before}), some not"
        if flush == "lag":
            assert not (code / "Server" / "CrashProj" / ".inventory_cache.json").exists(), \
                "the local inventory never reached the disk"

        r, out = _run(code, work, "recover", flush)
        assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-2000:]
        begin = json.loads(next(x for x in out if x.startswith("BEGIN "))[6:])
        assert begin["unclean"] is True, "the new process knows the last run did not stop cleanly"
        result = json.loads(next(x for x in out if x.startswith("RESULT "))[7:])
        assert result["complete"] is True and result["errors"] == 0, result
        if flush == "lag":
            assert result["adopted"]["files"] == published_before, \
                "files already published were adopted, not sent again"
            assert result["dispatched"] == N_FILES - published_before, result
        _verify_exactly_once_with_right_bytes(code, work)
        assert json.loads(state_file.read_text())["running"] is False, "a clean stop cleared the marker"

        before = json.dumps(_remote(work), sort_keys=True)
        r2, out2 = _run(code, work, "clean", flush)
        assert r2.returncode == 0, r2.stdout[-2000:] + r2.stderr[-2000:]
        begin2 = json.loads(next(x for x in out2 if x.startswith("BEGIN "))[6:])
        res2 = json.loads(next(x for x in out2 if x.startswith("RESULT "))[7:])
        assert begin2["unclean"] is False, "after a clean stop the next start is a normal start"
        assert res2["dispatched"] == 0 and res2["folders_dispatched"] == 0, res2
        assert json.dumps(_remote(work), sort_keys=True) == before, "nothing extra was sent"
        _verify_exactly_once_with_right_bytes(code, work)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
