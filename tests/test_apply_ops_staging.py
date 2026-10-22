"""
tests/test_apply_ops_staging.py
───────────────────────────────
Stage 6, task 8: tests for the receiver staging rename (v25.7E, guide
Section 2.1).

What the code promises, and what this file proves with a real temp folder
and a fake Drive:

  1. While a download is running, ONLY "<name>.mpsas-part" exists on disk.
     The real name never appears until the download is finished.
  2. The real name appears only after the whole-file checksum passes: the
     checksum is computed on the staging file, and a single
     os.replace(staging, real) follows it.
  3. A download whose whole-file checksum fails leaves no final file; the
     staging leftover is deleted, the inventory entry is cleared, and a
     retry is requested (the retry itself is stubbed so no second
     download starts).

Same conventions as tests/test_apply_ops_section1i.py and
tests/test_apply_ops_section6c.py: standalone script (no pytest needed),
the real sync_engine.apply_ops module with targeted attributes
monkeypatched, test-local worker pools, every touched global restored.

Run with:
    python tests/test_apply_ops_staging.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import hashlib
import os
import shutil
import sys
import tempfile
import threading
import time
import uuid as uuid_mod
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import Gate                          # noqa: E402
from sync_engine import state, apply_ops                    # noqa: E402
from sync_engine.thread_registry import ThreadRegistry       # noqa: E402
from sync_engine.worker_pool import ElasticWorkerPool         # noqa: E402


def _fresh_gates():
    gates = {
        "bandwidth": Gate("bandwidth", floor=1.0, safety_ceiling=64.0, window_size=64),
        "disk_io":   Gate("disk_io", floor=1.0, safety_ceiling=64.0, window_size=64),
        "admission": Gate("admission", floor=4.0, safety_ceiling=32.0, window_size=64),
    }
    state.LOCAL_GATES.clear()
    state.LOCAL_GATES.update(gates)
    return gates


class _FakeFile:
    """One synthetic inbound file with N intact chunks. Every chunk is
    exactly `chunk_size` bytes so the whole-file hash is the concatenation
    in index order (same convention as the 1I and 6C tests)."""

    def __init__(self, tmpdir: Path, name: str, n_chunks: int, chunk_size: int = 256):
        self.file_uuid = str(uuid_mod.uuid4())
        self.n_chunks = n_chunks
        self.chunk_size = chunk_size
        self.chunk_content = {}
        self.chunks_meta = {}
        whole = b""
        for i in range(n_chunks):
            content = bytes([i % 256 + 1]) * chunk_size
            whole += content
            gid = f"gdrive-{self.file_uuid}-{i}"
            self.chunk_content[gid] = content
            self.chunks_meta[str(i)] = {
                "status": "READY", "gdrive_id": gid,
                "hash": hashlib.sha256(content).hexdigest(),
            }
        self.whole_file_hash = hashlib.sha256(whole).hexdigest()
        self.local_path = tmpdir / name
        self.staging_path = Path(str(self.local_path) + apply_ops.STAGING_FILE_SUFFIX)
        self.meta = {
            "name": name,
            "size_bytes": len(whole),
            "parent_id": "root",
            "checksum": self.whole_file_hash,
            "total_chunks": n_chunks,
        }


class _Env:
    """Installs the fake environment on apply_ops and undoes it in
    close(). The real _apply_create_file_body runs unchanged, so the real
    ghost-shell step creates the staging file; only the outside world
    (Drive, inventory, pools) is faked."""

    _NAMES = ("get_drive_service", "drive_download_chunk", "get_local_inventory",
              "save_local_inventory", "_uuid_to_local_path_from_inv",
              "mark_transfer_server_done", "CHUNK_SIZE", "DOWNLOAD_POOL",
              "DOWNLOAD_CHUNK_POOL", "_sha256", "_apply_create_file_body")

    def __init__(self, tmpdir: Path, f: _FakeFile, project: str, on_chunk=None):
        self.tmpdir, self.f, self.project = tmpdir, f, project
        self.inv = {"files": {}, "folders": {}}
        self.events = []            # ordered ("hash"/"replace", ...) records
        self._events_lock = threading.Lock()
        self._orig = {n: getattr(apply_ops, n) for n in self._NAMES}
        self._orig_replace = os.replace

        apply_ops.CHUNK_SIZE = f.chunk_size
        apply_ops.get_drive_service = lambda: "fake-drive-service"
        apply_ops.get_local_inventory = lambda proj: self.inv
        apply_ops.save_local_inventory = lambda proj, inv: None
        apply_ops._uuid_to_local_path_from_inv = lambda proj, uid, inv: f.local_path
        apply_ops.mark_transfer_server_done = lambda proj, uid, server: None

        def fake_download_chunk(service, gdrive_id):
            if on_chunk is not None:
                on_chunk()
            time.sleep(0.05)   # keep the download in flight long enough to observe
            return f.chunk_content[gdrive_id]
        apply_ops.drive_download_chunk = fake_download_chunk

        # Spies: record the ORDER of the whole-file hash and the rename,
        # and what exists at the moment each happens. Only events about
        # this test's own two file names are kept.
        names = {f.local_path.name, f.staging_path.name}

        def spy_sha(path, *a, **k):
            p = Path(path)
            if p.name in names:
                self._record(("hash", p.name, f.local_path.exists()))
            return self._orig["_sha256"](path, *a, **k)
        apply_ops._sha256 = spy_sha

        def spy_replace(src, dst, *a, **k):
            s, d = Path(src), Path(dst)
            if s.name in names or d.name in names:
                self._record(("replace", s.name, d.name, d.exists()))
            return self._orig_replace(src, dst, *a, **k)
        os.replace = spy_replace

        # test-local pools so shared process-wide pools are never touched
        self.file_pool = ElasticWorkerPool("test_staging_download_pool", 1,
                                           registry=ThreadRegistry())
        self.chunk_pool = ElasticWorkerPool("test_staging_download_chunk_pool", 2,
                                            registry=ThreadRegistry())
        apply_ops.DOWNLOAD_POOL = self.file_pool
        apply_ops.DOWNLOAD_CHUNK_POOL = self.chunk_pool

        state.PROJECT_SYNC_STATE[project] = {
            "transfer": {f.file_uuid: {"chunks": f.chunks_meta}}
        }

    def _record(self, ev):
        with self._events_lock:
            self.events.append(ev)

    def run_download(self, gsid: str, timeout: float = 20.0):
        """Start the real apply and wait until the download thread has
        released the apply guard (it does so in its own `finally`)."""
        apply_ops._apply_create_file(self.project, self.f.file_uuid, self.f.meta, gsid=gsid)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with apply_ops._APPLYING_UUIDS_LOCK:
                busy = self.f.file_uuid in apply_ops._APPLYING_UUIDS
            if not busy:
                return
            time.sleep(0.02)
        raise AssertionError("download did not finish within the test deadline")

    def close(self):
        os.replace = self._orig_replace
        for n, v in self._orig.items():
            setattr(apply_ops, n, v)
        apply_ops._finish_apply(self.f.file_uuid)
        state.clear_ready_event(self.f.file_uuid)
        state.PROJECT_SYNC_STATE.pop(self.project, None)
        with apply_ops._corruption_retry_lock:
            apply_ops._corruption_retry_counts.pop(self.f.file_uuid, None)


# ──────────────────────────────────────────────────────────────────────────
# 1. During the download only the staging name exists
# ──────────────────────────────────────────────────────────────────────────

def test_only_staging_name_exists_during_download():
    """Every fake chunk download lists the folder while that chunk is in
    flight. The real name must be absent in every listing and the staging
    name present. If chunk writes ever went to the real name again, the
    real name would show up in a later listing and this test fails."""
    _fresh_gates()
    tmpdir = Path(tempfile.mkdtemp())
    f = _FakeFile(tmpdir, "staging_visible.bin", n_chunks=6)
    listings = []
    lock = threading.Lock()

    def on_chunk():
        with lock:
            listings.append(sorted(p.name for p in tmpdir.iterdir()))

    env = _Env(tmpdir, f, "TestProject-8-during", on_chunk=on_chunk)
    try:
        env.run_download("gsid-t8-0001")
        assert len(listings) >= f.n_chunks, (
            f"only {len(listings)} folder listings were taken for {f.n_chunks} "
            f"chunks -- the in-flight check would be vacuous")
        for i, names in enumerate(listings):
            assert f.local_path.name not in names, (
                f"real name '{f.local_path.name}' was visible while chunk "
                f"download #{i} was in flight (folder held {names}) -- chunk "
                f"writes must go to the .mpsas-part name only")
            assert f.staging_path.name in names, (
                f"staging file '{f.staging_path.name}' missing during chunk "
                f"download #{i} (folder held {names})")
        # and the download itself must have completed correctly
        assert f.local_path.exists(), "real file never appeared after the download"
        assert not f.staging_path.exists(), "staging file left behind after success"
        assert hashlib.sha256(f.local_path.read_bytes()).hexdigest() == f.whole_file_hash, (
            "final file content does not match the submitted content")
    finally:
        env.close()
        shutil.rmtree(tmpdir, ignore_errors=True)


# ──────────────────────────────────────────────────────────────────────────
# 2. The real name appears only after the whole-file checksum passes
# ──────────────────────────────────────────────────────────────────────────

def test_real_name_appears_only_after_checksum_passes():
    """The whole-file hash must be computed on the staging file while the
    real name does not exist yet, and exactly one os.replace(staging, real)
    must follow it."""
    _fresh_gates()
    tmpdir = Path(tempfile.mkdtemp())
    f = _FakeFile(tmpdir, "checksum_first.bin", n_chunks=4)
    env = _Env(tmpdir, f, "TestProject-8-order")
    try:
        env.run_download("gsid-t8-0002")
        hashes = [(i, e) for i, e in enumerate(env.events) if e[0] == "hash"]
        replaces = [(i, e) for i, e in enumerate(env.events) if e[0] == "replace"]

        assert hashes, "the whole-file hash was never computed"
        assert len(replaces) == 1, (
            f"expected exactly one os.replace for this file, saw {len(replaces)}: "
            f"{[e for _, e in replaces]}")

        for _, (_, hashed_name, real_existed) in hashes:
            assert hashed_name == f.staging_path.name, (
                f"whole-file hash computed on '{hashed_name}', not on the staging "
                f"file '{f.staging_path.name}'")
            assert not real_existed, (
                "the real name already existed when the whole-file hash ran -- "
                "it must only appear after the checksum passes")

        r_idx, (_, src, dst, dst_existed) = replaces[0]
        assert src == f.staging_path.name and dst == f.local_path.name, (
            f"os.replace moved '{src}' -> '{dst}', expected "
            f"'{f.staging_path.name}' -> '{f.local_path.name}'")
        assert not dst_existed, "the real name existed before the atomic rename"
        assert max(i for i, _ in hashes) < r_idx, (
            "os.replace ran BEFORE the whole-file hash finished -- the rename "
            "must come only after the checksum passes")

        assert f.local_path.exists() and not f.staging_path.exists()
        assert hashlib.sha256(f.local_path.read_bytes()).hexdigest() == f.whole_file_hash
    finally:
        env.close()
        shutil.rmtree(tmpdir, ignore_errors=True)


# ──────────────────────────────────────────────────────────────────────────
# 3. A corrupt download leaves no final file and the staging leftover goes
# ──────────────────────────────────────────────────────────────────────────

def test_corrupt_download_leaves_no_final_file_and_cleans_staging():
    """Every chunk is intact (each passes its own hash) but the file's
    expected whole-file checksum is wrong, so the final check fails. The
    retry is stubbed: the first call (the real apply) runs normally, any
    later call (the corruption retry) is only counted."""
    _fresh_gates()
    tmpdir = Path(tempfile.mkdtemp())
    f = _FakeFile(tmpdir, "corrupt.bin", n_chunks=3)
    f.meta["checksum"] = hashlib.sha256(b"this is not the file").hexdigest()
    env = _Env(tmpdir, f, "TestProject-8-corrupt")

    calls = {"n": 0}
    calls_lock = threading.Lock()
    real_body = env._orig["_apply_create_file_body"]

    def counting_body(*a, **k):
        with calls_lock:
            calls["n"] += 1
            n = calls["n"]
        if n == 1:
            return real_body(*a, **k)   # the genuine first apply
        return False                    # corruption retry: stubbed, no 2nd download
    apply_ops._apply_create_file_body = counting_body

    try:
        env.run_download("gsid-t8-0003")

        assert calls["n"] == 2, (
            f"expected 1 real apply + 1 retry request, saw {calls['n']} calls")
        with apply_ops._corruption_retry_lock:
            attempts = apply_ops._corruption_retry_counts.get(f.file_uuid)
        assert attempts == 1, f"expected corruption retry count 1, got {attempts}"

        assert not f.local_path.exists(), (
            "a final file exists although the whole-file checksum failed")
        assert not f.staging_path.exists(), (
            "the staging leftover was not deleted after the checksum failure")
        leftovers = sorted(p.name for p in tmpdir.iterdir())
        assert leftovers == [], f"folder should be empty, holds {leftovers}"
        assert f.file_uuid not in env.inv["files"], (
            "the inventory entry for the corrupt file was not cleared")
        assert not [e for e in env.events if e[0] == "replace"], (
            "os.replace ran although the checksum failed")
    finally:
        env.close()
        shutil.rmtree(tmpdir, ignore_errors=True)


TESTS = [
    test_only_staging_name_exists_during_download,
    test_real_name_appears_only_after_checksum_passes,
    test_corrupt_download_leaves_no_final_file_and_cleans_staging,
]


def main():
    passed = 0
    failed = 0
    for test in TESTS:
        try:
            test()
            print(f"PASS: {test.__name__}")
            passed += 1
        except AssertionError as e:
            print(f"FAIL: {test.__name__} -- {e}")
            failed += 1
        except Exception as e:
            print(f"ERROR: {test.__name__} -- {type(e).__name__}: {e}")
            failed += 1
    print(f"\n{passed}/{len(TESTS)} passed")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
