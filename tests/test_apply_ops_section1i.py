"""
tests/test_apply_ops_section1i.py
──────────────────────────────────
Acceptance tests for MultiGate Phase 1, Section 1I — inbound
DOWNLOAD_CHUNK_POOL (post-1F correction).

Why this file exists, and why it's separate from
tests/test_apply_ops_section1f.py: 1F's own acceptance test
(test_concurrency_bounded_by_download_pool_limit) only ever exercises
single-chunk files, so it never drives the code path this section
fixes — a file's own CHUNK-level fan-out, inside
_download_file_chunks(), which through v25.8E was still a hardcoded
`ThreadPoolExecutor(max_workers=5)`, completely unbounded by any gate,
regardless of what DOWNLOAD_POOL's limit was set to.

This file's central test (test_chunk_concurrency_bounded_by_download_
chunk_pool_limit) is the one that would have caught that: a SINGLE
multi-chunk file, with DOWNLOAD_CHUNK_POOL deliberately set below the
number of chunks ready at once, asserting observed chunk-download
concurrency never exceeds the pool's limit. Confirmed failing against
the pre-1I code (5 concurrent chunk downloads observed against a
pool/executor "limit" of 1) before this fix; confirmed passing after.

Same conventions as tests/test_apply_ops_section1f.py: standalone
script (no pytest dependency), real sync_engine.apply_ops module with
targeted attributes monkeypatched, a real (test-local) ElasticWorkerPool
+ ThreadRegistry so pool state never leaks into the shared process-wide
instances apply_ops.py constructs at import time.

Run with:
    python tests/test_apply_ops_section1i.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import hashlib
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


class _FakeMultiChunkFile:
    """One synthetic inbound file with N chunks, all "ready" at once —
    unlike test_apply_ops_section1f.py's _FakeFile (single-chunk only,
    by design — that file tests DOWNLOAD_POOL, the per-file gate). This
    class exists specifically to put more than one chunk in flight for
    the SAME file at the SAME time, which is what DOWNLOAD_CHUNK_POOL
    exists to bound.

    Every chunk is exactly `chunk_size` bytes, matching the
    apply_ops.CHUNK_SIZE the test installs (same convention
    tests/test_apply_ops_section6c.py's test_reference_hardware_
    regression_end_to_end uses) — _write_chunk_with_backoff() seeks to
    `chunk_index * CHUNK_SIZE` when writing into the staging file, so a
    fixed, uniform chunk_size is what makes "concatenate all chunks in
    index order" the correct way to compute the expected whole-file
    hash."""

    def __init__(self, tmpdir: Path, name: str, n_chunks: int, chunk_size: int = 256):
        self.file_uuid = str(uuid_mod.uuid4())
        self.n_chunks = n_chunks
        self.chunk_size = chunk_size
        self.chunk_content = {}
        self.chunks_meta = {}
        whole = b""
        for i in range(n_chunks):
            # One repeated byte per chunk, unique per index — easy to
            # eyeball and guarantees each chunk's hash differs.
            content = bytes([i % 256]) * chunk_size
            whole += content
            gid = f"gdrive-{self.file_uuid}-{i}"
            h = hashlib.sha256(content).hexdigest()
            self.chunk_content[gid] = content
            self.chunks_meta[str(i)] = {"status": "READY", "gdrive_id": gid, "hash": h}
        self.whole_file_hash = hashlib.sha256(whole).hexdigest()
        self.local_path = tmpdir / name
        self.meta = {
            "name": name,
            "size_bytes": len(whole),
            "parent_id": "root",
            "checksum": self.whole_file_hash,
            "total_chunks": n_chunks,
        }


class _ConcurrencyProbe:
    def __init__(self):
        self._lock = threading.Lock()
        self._active = 0
        self.max_active = 0

    def enter(self):
        with self._lock:
            self._active += 1
            self.max_active = max(self.max_active, self._active)

    def exit(self):
        with self._lock:
            self._active -= 1


def _install_fake_environment(tmpdir: Path, f: _FakeMultiChunkFile, project: str,
                               concurrency_probe: _ConcurrencyProbe):
    originals = {
        "get_drive_service": apply_ops.get_drive_service,
        "drive_download_chunk": apply_ops.drive_download_chunk,
        "get_local_inventory": apply_ops.get_local_inventory,
        "save_local_inventory": apply_ops.save_local_inventory,
        "_uuid_to_local_path_from_inv": apply_ops._uuid_to_local_path_from_inv,
        "mark_transfer_server_done": apply_ops.mark_transfer_server_done,
        "CHUNK_SIZE": apply_ops.CHUNK_SIZE,
    }
    # [same convention as tests/test_apply_ops_section6c.py] Shrink
    # CHUNK_SIZE for the duration of this test so `chunk_index *
    # CHUNK_SIZE` seeks land at small, test-friendly offsets, and
    # pre-size the staging ghost-shell file to match — real code does
    # this via the pre-Phase-1 ghost-shell-creation step; the test
    # recreates just the pre-condition _write_chunk_with_backoff needs.
    apply_ops.CHUNK_SIZE = f.chunk_size
    staging_path = Path(str(f.local_path) + apply_ops.STAGING_FILE_SUFFIX)
    staging_path.write_bytes(b"\x00" * (f.n_chunks * f.chunk_size))

    fake_inv = {"files": {}, "folders": {}}

    def fake_get_local_inventory(proj):
        return fake_inv

    def fake_save_local_inventory(proj, inv):
        pass

    def fake_uuid_to_local_path_from_inv(proj, uid, inv):
        return f.local_path

    def fake_get_drive_service():
        return "fake-drive-service"

    def fake_download_chunk(service, gdrive_id):
        concurrency_probe.enter()
        try:
            # Deliberately much longer than the chunk count so overlap,
            # if the gate is broken, is unmissable rather than a timing
            # fluke.
            time.sleep(0.15)
            return f.chunk_content[gdrive_id]
        finally:
            concurrency_probe.exit()

    def fake_mark_transfer_server_done(proj, file_uuid, server):
        pass

    apply_ops.get_drive_service = fake_get_drive_service
    apply_ops.drive_download_chunk = fake_download_chunk
    apply_ops.get_local_inventory = fake_get_local_inventory
    apply_ops.save_local_inventory = fake_save_local_inventory
    apply_ops._uuid_to_local_path_from_inv = fake_uuid_to_local_path_from_inv
    apply_ops.mark_transfer_server_done = fake_mark_transfer_server_done

    state.PROJECT_SYNC_STATE[project] = {
        "transfer": {f.file_uuid: {"chunks": f.chunks_meta}}
    }

    return originals


def _restore(originals: dict):
    for name, value in originals.items():
        setattr(apply_ops, name, value)


# ══════════════════════════════════════════════════════════════════════════
# 1. The bare ThreadPoolExecutor(max_workers=5) is genuinely gone
# ══════════════════════════════════════════════════════════════════════════

def test_no_bare_threadpoolexecutor_in_download_file_chunks():
    """The literal pre-1I bug: apply_ops.py imported
    concurrent.futures.ThreadPoolExecutor and used it, unguarded by any
    gate, inside _download_file_chunks(). Confirm the import is gone
    from the module entirely — not just unused — so it can't quietly
    come back."""
    import sync_engine.apply_ops as mod
    assert not hasattr(mod, "ThreadPoolExecutor"), (
        "apply_ops.py should no longer import ThreadPoolExecutor at all "
        "— the Section 1I fix replaced its only use with "
        "DOWNLOAD_CHUNK_POOL.submit()")
    assert not hasattr(mod, "as_completed"), (
        "apply_ops.py should no longer import as_completed — it was only "
        "used alongside the now-removed ThreadPoolExecutor")


# ══════════════════════════════════════════════════════════════════════════
# 2. The actual bug: chunk concurrency within ONE file, bounded by the pool
# ══════════════════════════════════════════════════════════════════════════

def test_chunk_concurrency_bounded_by_download_chunk_pool_limit():
    """The test 1F's own acceptance check couldn't catch, because it only
    ever used single-chunk files: fire ONE file with many chunks all
    ready simultaneously, with DOWNLOAD_CHUNK_POOL deliberately set
    below the chunk count, and confirm observed concurrent chunk
    downloads never exceed that limit.

    Against the pre-1I code, this reliably observed 5 concurrent chunk
    downloads (the hardcoded ThreadPoolExecutor(max_workers=5)) despite
    a pool limit of 2 — the exact gap this section closes.
    """
    gates = _fresh_gates()
    tmpdir = Path(tempfile.mkdtemp())
    project = "TestProject-1I-chunk-concurrency"
    limit = 2
    n_chunks = 12  # comfortably more than `limit` and more than the old
                   # hardcoded 5, so this can't pass by accident either way
    try:
        f = _FakeMultiChunkFile(tmpdir, "big_multichunk.bin", n_chunks)
        probe = _ConcurrencyProbe()
        originals = _install_fake_environment(tmpdir, f, project, probe)

        file_registry = ThreadRegistry()
        chunk_registry = ThreadRegistry()
        test_file_pool = ElasticWorkerPool("test_download_pool", 1, registry=file_registry)
        test_chunk_pool = ElasticWorkerPool("test_download_chunk_pool", limit,
                                             registry=chunk_registry)
        real_file_pool = apply_ops.DOWNLOAD_POOL
        real_chunk_pool = apply_ops.DOWNLOAD_CHUNK_POOL
        apply_ops.DOWNLOAD_POOL = test_file_pool
        apply_ops.DOWNLOAD_CHUNK_POOL = test_chunk_pool
        try:
            apply_ops._apply_create_file(project, f.file_uuid, f.meta, gsid="gsid-1i-0001")

            # Poll until the file lands with the right final content, or
            # time out.
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if f.local_path.exists():
                    try:
                        if hashlib.sha256(f.local_path.read_bytes()).hexdigest() == f.whole_file_hash:
                            break
                    except OSError:
                        pass
                time.sleep(0.05)
        finally:
            apply_ops.DOWNLOAD_POOL = real_file_pool
            apply_ops.DOWNLOAD_CHUNK_POOL = real_chunk_pool
            _restore(originals)

        assert f.local_path.exists(), "download never completed within the test deadline"
        written_hash = hashlib.sha256(f.local_path.read_bytes()).hexdigest()
        assert written_hash == f.whole_file_hash, (
            "downloaded content does not match what was submitted")

        assert probe.max_active <= limit, (
            f"observed {probe.max_active} concurrent chunk downloads for a "
            f"SINGLE file with download_chunk_pool limit={limit} — chunk "
            f"dispatch must be bounded by DOWNLOAD_CHUNK_POOL, not by a "
            f"hardcoded constant")
        assert probe.max_active > 1, (
            f"observed max_active={probe.max_active} — concurrency was "
            f"never genuinely exercised, so the <= limit assertion above "
            f"would be vacuous. Increase n_chunks or the fake sleep if "
            f"this fires.")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
        apply_ops._finish_apply(f.file_uuid)
        state.clear_ready_event(f.file_uuid)
        state.PROJECT_SYNC_STATE.pop(project, None)


# ══════════════════════════════════════════════════════════════════════════
# 3. Concurrency across MULTIPLE files sharing the same chunk pool
# ══════════════════════════════════════════════════════════════════════════

def test_chunk_pool_shared_correctly_across_multiple_files():
    """DOWNLOAD_CHUNK_POOL is process-wide, shared by every file
    currently downloading (not one pool per file) — confirm two files'
    chunk downloads, submitted through a large enough DOWNLOAD_POOL to
    run both files concurrently, still respect ONE shared
    DOWNLOAD_CHUNK_POOL limit across both of them combined."""
    gates = _fresh_gates()
    tmpdir = Path(tempfile.mkdtemp())
    project = "TestProject-1I-shared-chunk-pool"
    chunk_limit = 3
    try:
        f1 = _FakeMultiChunkFile(tmpdir, "file_a.bin", 8)
        f2 = _FakeMultiChunkFile(tmpdir, "file_b.bin", 8)
        probe = _ConcurrencyProbe()

        originals1 = _install_fake_environment(tmpdir, f1, project, probe)
        # f2 needs its own pre-sized staging shell too — the ghost-shell
        # pre-sizing inside _install_fake_environment only covered f1.
        staging_path_2 = Path(str(f2.local_path) + apply_ops.STAGING_FILE_SUFFIX)
        staging_path_2.write_bytes(b"\x00" * (f2.n_chunks * f2.chunk_size))
        # Merge f2's transfer state in alongside f1's rather than
        # overwriting it — _install_fake_environment sets
        # PROJECT_SYNC_STATE[project] fresh, so call it once more and
        # merge.
        state.PROJECT_SYNC_STATE[project]["transfer"][f2.file_uuid] = {
            "chunks": f2.chunks_meta
        }
        combined_content = dict(f1.chunk_content)
        combined_content.update(f2.chunk_content)

        def fake_download_chunk(service, gdrive_id):
            probe.enter()
            try:
                time.sleep(0.15)
                return combined_content[gdrive_id]
            finally:
                probe.exit()

        apply_ops.drive_download_chunk = fake_download_chunk

        def fake_uuid_to_local_path_from_inv(proj, uid, inv):
            return f1.local_path if uid == f1.file_uuid else f2.local_path

        apply_ops._uuid_to_local_path_from_inv = fake_uuid_to_local_path_from_inv

        file_registry = ThreadRegistry()
        chunk_registry = ThreadRegistry()
        test_file_pool = ElasticWorkerPool("test_download_pool", 2, registry=file_registry)
        test_chunk_pool = ElasticWorkerPool("test_download_chunk_pool", chunk_limit,
                                             registry=chunk_registry)
        real_file_pool = apply_ops.DOWNLOAD_POOL
        real_chunk_pool = apply_ops.DOWNLOAD_CHUNK_POOL
        apply_ops.DOWNLOAD_POOL = test_file_pool
        apply_ops.DOWNLOAD_CHUNK_POOL = test_chunk_pool
        try:
            apply_ops._apply_create_file(project, f1.file_uuid, f1.meta, gsid="gsid-1i-a")
            apply_ops._apply_create_file(project, f2.file_uuid, f2.meta, gsid="gsid-1i-b")

            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                done1 = f1.local_path.exists() and hashlib.sha256(
                    f1.local_path.read_bytes()).hexdigest() == f1.whole_file_hash
                done2 = f2.local_path.exists() and hashlib.sha256(
                    f2.local_path.read_bytes()).hexdigest() == f2.whole_file_hash
                if done1 and done2:
                    break
                time.sleep(0.05)
        finally:
            apply_ops.DOWNLOAD_POOL = real_file_pool
            apply_ops.DOWNLOAD_CHUNK_POOL = real_chunk_pool
            _restore(originals1)

        assert f1.local_path.exists() and f2.local_path.exists(), (
            "both downloads should have completed within the test deadline")
        assert probe.max_active <= chunk_limit, (
            f"observed {probe.max_active} concurrent chunk downloads across "
            f"2 files sharing one DOWNLOAD_CHUNK_POOL with limit="
            f"{chunk_limit} — the pool must bound total chunk concurrency "
            f"across every file in flight, not per-file")
        assert probe.max_active > 1, (
            "concurrency was never genuinely exercised across the two files")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
        apply_ops._finish_apply(f1.file_uuid)
        apply_ops._finish_apply(f2.file_uuid)
        state.clear_ready_event(f1.file_uuid)
        state.clear_ready_event(f2.file_uuid)
        state.PROJECT_SYNC_STATE.pop(project, None)


# ══════════════════════════════════════════════════════════════════════════
# 4. resize_download_chunk_pool() contract
# ══════════════════════════════════════════════════════════════════════════

def test_resize_download_chunk_pool_matches_established_contract():
    """Same "returns new limit, never below 1" contract every other
    resize_*() function in this codebase already guarantees
    (resize_transfer_semaphore, resize_large_payload_semaphore,
    resize_download_pool)."""
    real_pool = apply_ops.DOWNLOAD_CHUNK_POOL
    test_registry = ThreadRegistry()
    apply_ops.DOWNLOAD_CHUNK_POOL = ElasticWorkerPool(
        "test_download_chunk_pool", 4, registry=test_registry)
    try:
        assert apply_ops.resize_download_chunk_pool(9) == 9
        assert apply_ops.DOWNLOAD_CHUNK_POOL.current_limit == 9
        assert apply_ops.resize_download_chunk_pool(0) == 1, (
            "resize_download_chunk_pool(0) must clamp to 1, never resize "
            "the pool to 0 permits/workers")
        assert apply_ops.resize_download_chunk_pool(-5) == 1, (
            "a negative target must also clamp to 1")
    finally:
        apply_ops.DOWNLOAD_CHUNK_POOL = real_pool


TESTS = [
    test_no_bare_threadpoolexecutor_in_download_file_chunks,
    test_chunk_concurrency_bounded_by_download_chunk_pool_limit,
    test_chunk_pool_shared_correctly_across_multiple_files,
    test_resize_download_chunk_pool_matches_established_contract,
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
            print(f"FAIL: {test.__name__} — {e}")
            failed += 1
        except Exception as e:
            print(f"ERROR: {test.__name__} — {type(e).__name__}: {e}")
            failed += 1
    print(f"\n{passed}/{len(TESTS)} passed")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
