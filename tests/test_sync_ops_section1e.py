"""
tests/test_sync_ops_section1e.py
───────────────────────────────────
Acceptance test for Section 1E (Outbound dispatch cutover, sync_ops.py) —
MPSAS_Phase1_Developer_Guide.docx, Section 1E; MultiGate_Status_and_Roadmap.docx,
Phase 1, Step 2.

Section 1E replaced `with transfer_pool:` (hold one permit for the whole
file) + an inline `ThreadPoolExecutor(max_workers=5)` (5 fresh OS threads
per file, every file) inside sync_ops._upload_file_chunks() with calls into
the ElasticWorkerPool selected by is_huge_payload() — transfer_pool.submit()
per chunk, completion signalled back over a queue.Queue instead of
as_completed(futures). The guide's own Acceptance Check for this section:

  - tests/test_concurrency_fix.py and tests/test_pool_split_section5c_i.py
    pass unmodified (covered by re-running those two files directly, not
    reproduced here).
  - "a multi-chunk upload still reports one disk_io and one bandwidth
    sample per chunk, in the same shape as before" — this file's
    test_one_disk_io_and_one_bandwidth_sample_per_chunk.

This file adds the tests the guide describes as a "manual/log check" in
automated form, plus the behavioral invariants Section 1E's own scope
promises to preserve byte-for-byte: the 50%-failure abort threshold, the
chunk_payload assembly (idx -> result, order-independent), and — the actual
point of Section 1E — that concurrency is now bounded by the pool's
current_limit rather than by a fixed max_workers=5 re-created per file.

Standalone script (no pytest dependency), same convention as
tests/test_apply_ops_section6c.py / tests/test_pool_split_section5c_i.py:
    python tests/test_sync_ops_section1e.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import shutil
import sys
import tempfile
import threading
import time
import uuid as uuid_mod
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import Gate                                        # noqa: E402
from sync_engine import state, sync_ops                                  # noqa: E402
from sync_engine.worker_pool import ElasticWorkerPool                    # noqa: E402


def _fresh_gates():
    """Real Gate objects installed into state.LOCAL_GATES so
    report_chunk_result() actually records into them — same pattern as
    tests/test_apply_ops_section6c.py's _fresh_gates()."""
    gates = {
        "bandwidth": Gate("bandwidth", floor=1.0, safety_ceiling=64.0, window_size=64),
        "disk_io":   Gate("disk_io", floor=1.0, safety_ceiling=64.0, window_size=64),
        "admission": Gate("admission", floor=4.0, safety_ceiling=32.0, window_size=64),
    }
    state.LOCAL_GATES.clear()
    state.LOCAL_GATES.update(gates)
    return gates


class _FakeFbRef:
    """Stands in for firebase_client._fb_ref("/") — records every atomic
    bundle sync_ops tries to push instead of touching a real Firebase
    connection."""

    def __init__(self, sink: list):
        self._sink = sink

    def update(self, payload: dict):
        self._sink.append(payload)


def _make_local_path(tmpdir, total_chunks, chunk_size):
    local_path = Path(tmpdir) / "section1e_upload_target.bin"
    local_path.write_bytes(b"x" * (chunk_size * total_chunks))
    return local_path


def _patch_upload_environment(tmpdir, chunk_size, fb_sink, upload_ok_for_idx):
    """Monkeypatches every sync_ops module-level name _upload_file_chunks
    touches outside of the pool-dispatch logic itself, so these tests
    exercise the REAL dispatch/reporting/assembly code path Section 1E
    changed, without needing a real Drive service or Firebase project.
    Returns a dict of the originals, for restoration in a finally block.
    """
    originals = {
        "CHUNK_SIZE":          sync_ops.CHUNK_SIZE,
        "get_drive_service":   sync_ops.get_drive_service,
        "drive_upload_chunk":  sync_ops.drive_upload_chunk,
        "_fb_ref":             sync_ops._fb_ref,
        "get_local_inventory": sync_ops.get_local_inventory,
        "save_local_inventory": sync_ops.save_local_inventory,
    }

    sync_ops.CHUNK_SIZE = chunk_size
    sync_ops.get_drive_service = lambda: "fake-drive-service"

    def _fake_drive_upload_chunk(service, chunk_data, name):
        idx = int(name.rsplit("_", 1)[1])
        return f"gdrive-{idx}" if upload_ok_for_idx(idx) else None

    sync_ops.drive_upload_chunk = _fake_drive_upload_chunk
    sync_ops._fb_ref = lambda path: _FakeFbRef(fb_sink)
    sync_ops.get_local_inventory = lambda project: {}
    sync_ops.save_local_inventory = lambda project, inv: None
    return originals


def _restore(originals):
    for name, value in originals.items():
        setattr(sync_ops, name, value)


def test_dispatch_uses_pool_submit_not_threadpoolexecutor():
    """Section 1E's actual change: chunk work reaches transfer_pool via
    submit(), not a freshly-constructed ThreadPoolExecutor. Prove it by
    swapping in a spy pool for TRANSFER_SEMAPHORE and confirming submit()
    is called once per chunk, and that nothing in sync_ops still imports
    concurrent.futures.ThreadPoolExecutor."""
    import concurrent.futures  # noqa: F401 (stdlib import must still work)
    assert not hasattr(sync_ops, "ThreadPoolExecutor"), (
        "sync_ops.py must no longer import ThreadPoolExecutor directly — "
        "Section 1E removed the inline executor entirely")
    assert not hasattr(sync_ops, "as_completed"), (
        "sync_ops.py must no longer import as_completed — there are no "
        "Futures left to wait on now that submit() is fire-and-forget")

    gates = _fresh_gates()
    tmpdir = tempfile.mkdtemp()
    fb_sink = []
    chunk_size = 1024
    # Must stay BELOW HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD (4.0) so the 5C‑i
    # router picks TRANSFER_SEMAPHORE, the pool this test spies on — see
    # test_router_still_selects_large_payload_pool_for_huge_files below for
    # the >=threshold half of the router.
    total_chunks = 3
    try:
        local_path = _make_local_path(tmpdir, total_chunks, chunk_size)
        originals = _patch_upload_environment(
            tmpdir, chunk_size, fb_sink, upload_ok_for_idx=lambda idx: True)

        submit_calls = {"n": 0}
        real_transfer_pool = sync_ops.TRANSFER_SEMAPHORE

        class _SpyPool:
            current_limit = real_transfer_pool.current_limit

            def submit(self, fn, *args, **kwargs):
                submit_calls["n"] += 1
                # Still actually run the work on a real thread so the rest
                # of the pipeline (reporting, chunk_payload, atomic push)
                # completes normally — only counting the dispatch, not
                # replacing the concurrency mechanism itself.
                threading.Thread(target=fn, args=args, kwargs=kwargs, daemon=True).start()

        sync_ops.TRANSFER_SEMAPHORE = _SpyPool()
        try:
            meta = {"name": local_path.name, "size_bytes": local_path.stat().st_size}
            sync_ops._upload_file_chunks(
                "TestProject", str(uuid_mod.uuid4()), local_path,
                total_chunks, meta, path_key=str(local_path).lower())
            # Give the spy pool's real threads a moment to finish and for
            # the atomic push (which happens on the calling thread, after
            # every chunk_done.get() returns) to land.
            deadline = time.monotonic() + 5
            while not fb_sink and time.monotonic() < deadline:
                time.sleep(0.02)
        finally:
            sync_ops.TRANSFER_SEMAPHORE = real_transfer_pool
            _restore(originals)

        assert submit_calls["n"] == total_chunks, (
            f"expected exactly {total_chunks} submit() calls (one per "
            f"chunk), got {submit_calls['n']}")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_concurrency_bounded_by_pool_current_limit():
    """The actual fix: with the pool resized to limit=k, no more than k
    chunk workers ever run at once — even for a file with far more chunks
    than k, and even though every chunk 'work item' below sleeps briefly
    to make an overshoot observable. Uses a total_chunks well above
    HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD so it routes through
    LARGE_PAYLOAD_SEMAPHORE (swapped for an isolated pool below), giving
    room to have total_chunks >> limit."""
    gates = _fresh_gates()
    tmpdir = tempfile.mkdtemp()
    fb_sink = []
    chunk_size = 256
    total_chunks = 12
    limit = 3
    try:
        local_path = _make_local_path(tmpdir, total_chunks, chunk_size)
        originals = _patch_upload_environment(
            tmpdir, chunk_size, fb_sink, upload_ok_for_idx=lambda idx: True)

        # Real ElasticWorkerPool, isolated from the shared state.py
        # instance, so this test's resize can't affect any other test.
        test_pool = ElasticWorkerPool("test_1e_large_pool", limit)
        real_large_pool = sync_ops.LARGE_PAYLOAD_SEMAPHORE
        sync_ops.LARGE_PAYLOAD_SEMAPHORE = test_pool

        active = {"n": 0, "max": 0}
        active_lock = threading.Lock()
        real_drive_upload_chunk = sync_ops.drive_upload_chunk

        def _slow_drive_upload_chunk(service, chunk_data, name):
            with active_lock:
                active["n"] += 1
                active["max"] = max(active["max"], active["n"])
            time.sleep(0.08)
            try:
                return real_drive_upload_chunk(service, chunk_data, name)
            finally:
                with active_lock:
                    active["n"] -= 1

        sync_ops.drive_upload_chunk = _slow_drive_upload_chunk
        try:
            meta = {"name": local_path.name, "size_bytes": local_path.stat().st_size}
            sync_ops._upload_file_chunks(
                "TestProject", str(uuid_mod.uuid4()), local_path,
                total_chunks, meta, path_key=str(local_path).lower())
        finally:
            sync_ops.drive_upload_chunk = real_drive_upload_chunk
            sync_ops.LARGE_PAYLOAD_SEMAPHORE = real_large_pool
            _restore(originals)

        assert active["max"] <= limit, (
            f"observed {active['max']} concurrent chunk uploads against a "
            f"pool resized to limit={limit} — concurrency is not bounded "
            f"by current_limit")
        assert active["max"] > 1, (
            "sanity check: this test is meaningless if chunks never ran "
            "concurrently at all")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_one_disk_io_and_one_bandwidth_sample_per_chunk():
    """Guide's explicit Acceptance Check: 'a multi-chunk upload still
    reports one disk_io and one bandwidth sample per chunk, in the same
    shape as before.' report_chunk_result() is unchanged in this section —
    this proves the new dispatch path still calls it exactly as often."""
    gates = _fresh_gates()
    tmpdir = tempfile.mkdtemp()
    fb_sink = []
    chunk_size = 512
    total_chunks = 9
    try:
        local_path = _make_local_path(tmpdir, total_chunks, chunk_size)
        originals = _patch_upload_environment(
            tmpdir, chunk_size, fb_sink, upload_ok_for_idx=lambda idx: True)
        disk_io_before = gates["disk_io"].samples_seen
        bandwidth_before = gates["bandwidth"].samples_seen
        try:
            meta = {"name": local_path.name, "size_bytes": local_path.stat().st_size}
            sync_ops._upload_file_chunks(
                "TestProject", str(uuid_mod.uuid4()), local_path,
                total_chunks, meta, path_key=str(local_path).lower())
        finally:
            _restore(originals)

        disk_io_samples = gates["disk_io"].samples_seen - disk_io_before
        bandwidth_samples = gates["bandwidth"].samples_seen - bandwidth_before
        assert disk_io_samples == total_chunks, (
            f"expected {total_chunks} disk_io samples, got {disk_io_samples}")
        assert bandwidth_samples == total_chunks, (
            f"expected {total_chunks} bandwidth samples, got {bandwidth_samples}")
        assert len(fb_sink) == 1, "a fully-successful upload must push exactly one atomic bundle"
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_chunk_payload_assembly_is_order_independent():
    """chunk_payload must map every succeeding chunk's real index to its
    result regardless of which order the pool's persistent workers happen
    to finish in — the same guarantee as_completed(futures) gave before,
    now reconstructed from a plain completion queue."""
    gates = _fresh_gates()
    tmpdir = tempfile.mkdtemp()
    fb_sink = []
    chunk_size = 128
    total_chunks = 10
    try:
        local_path = _make_local_path(tmpdir, total_chunks, chunk_size)
        originals = _patch_upload_environment(
            tmpdir, chunk_size, fb_sink, upload_ok_for_idx=lambda idx: True)

        # Force completion order to be the reverse of submission order —
        # highest idx sleeps least, idx 0 sleeps most.
        real_drive_upload_chunk = sync_ops.drive_upload_chunk

        def _reordering_drive_upload_chunk(service, chunk_data, name):
            idx = int(name.rsplit("_", 1)[1])
            time.sleep(0.01 * (total_chunks - idx))
            return real_drive_upload_chunk(service, chunk_data, name)

        sync_ops.drive_upload_chunk = _reordering_drive_upload_chunk
        try:
            meta = {"name": local_path.name, "size_bytes": local_path.stat().st_size}
            sync_ops._upload_file_chunks(
                "TestProject", str(uuid_mod.uuid4()), local_path,
                total_chunks, meta, path_key=str(local_path).lower())
        finally:
            sync_ops.drive_upload_chunk = real_drive_upload_chunk
            _restore(originals)

        assert len(fb_sink) == 1
        # Extract the pushed transfer-bundle's "chunks" dict directly.
        transfer_key = next(k for k in fb_sink[0] if "/transfer/" in k)
        chunks = fb_sink[0][transfer_key]["chunks"]
        assert set(chunks.keys()) == {str(i) for i in range(total_chunks)}, (
            f"expected chunk indices 0..{total_chunks - 1}, got {sorted(chunks.keys())}")
        for i in range(total_chunks):
            assert chunks[str(i)]["gdrive_id"] == f"gdrive-{i}", (
                f"chunk {i} landed with the wrong result — index/result "
                f"pairing broke under out-of-order completion")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_fifty_percent_failure_threshold_still_aborts():
    """Section 1E's own scope: 'only the concurrency mechanism changes,
    not the per-chunk logic' — the abort-on->50%-failure rule must still
    fire, and a partial failure must still push nothing to Firebase."""
    gates = _fresh_gates()
    tmpdir = tempfile.mkdtemp()
    fb_sink = []
    chunk_size = 256
    total_chunks = 8  # 5 fail, 3 succeed -> < 50% succeed -> abort
    try:
        local_path = _make_local_path(tmpdir, total_chunks, chunk_size)
        originals = _patch_upload_environment(
            tmpdir, chunk_size, fb_sink, upload_ok_for_idx=lambda idx: idx < 3)
        try:
            meta = {"name": local_path.name, "size_bytes": local_path.stat().st_size}
            sync_ops._upload_file_chunks(
                "TestProject", str(uuid_mod.uuid4()), local_path,
                total_chunks, meta, path_key=str(local_path).lower())
        finally:
            _restore(originals)

        assert fb_sink == [], (
            "a file with more than 50% permanently-failed chunks must "
            "never push an atomic bundle")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_router_still_selects_large_payload_pool_for_huge_files():
    """Section 1E must not disturb the 5C‑i router — a huge-payload file
    still dispatches through LARGE_PAYLOAD_SEMAPHORE, now via submit()
    instead of `with LARGE_PAYLOAD_SEMAPHORE:`."""
    from sync_engine.config import HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD

    gates = _fresh_gates()
    tmpdir = tempfile.mkdtemp()
    fb_sink = []
    chunk_size = 64
    total_chunks = int(HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD) + 2  # comfortably >= threshold
    try:
        local_path = _make_local_path(tmpdir, total_chunks, chunk_size)
        originals = _patch_upload_environment(
            tmpdir, chunk_size, fb_sink, upload_ok_for_idx=lambda idx: True)

        submit_calls = {"n": 0}
        real_large_pool = sync_ops.LARGE_PAYLOAD_SEMAPHORE

        class _SpyPool:
            current_limit = real_large_pool.current_limit

            def submit(self, fn, *args, **kwargs):
                submit_calls["n"] += 1
                threading.Thread(target=fn, args=args, kwargs=kwargs, daemon=True).start()

        sync_ops.LARGE_PAYLOAD_SEMAPHORE = _SpyPool()
        try:
            meta = {"name": local_path.name, "size_bytes": local_path.stat().st_size}
            sync_ops._upload_file_chunks(
                "TestProject", str(uuid_mod.uuid4()), local_path,
                total_chunks, meta, path_key=str(local_path).lower())
            deadline = time.monotonic() + 5
            while not fb_sink and time.monotonic() < deadline:
                time.sleep(0.02)
        finally:
            sync_ops.LARGE_PAYLOAD_SEMAPHORE = real_large_pool
            _restore(originals)

        assert submit_calls["n"] == total_chunks, (
            f"expected the huge-payload file to route all {total_chunks} "
            f"chunk(s) through LARGE_PAYLOAD_SEMAPHORE.submit(), got "
            f"{submit_calls['n']} calls")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


TESTS = [
    test_dispatch_uses_pool_submit_not_threadpoolexecutor,
    test_concurrency_bounded_by_pool_current_limit,
    test_one_disk_io_and_one_bandwidth_sample_per_chunk,
    test_chunk_payload_assembly_is_order_independent,
    test_fifty_percent_failure_threshold_still_aborts,
    test_router_still_selects_large_payload_pool_for_huge_files,
]


def main():
    passed = 0
    failed = 0
    for t in TESTS:
        try:
            t()
        except AssertionError as e:
            print(f"FAIL: {t.__name__} — {e}")
            failed += 1
        except Exception as e:
            print(f"ERROR: {t.__name__} — {type(e).__name__}: {e}")
            failed += 1
        else:
            print(f"PASS: {t.__name__}")
            passed += 1
    print(f"\n{passed}/{len(TESTS)} passed")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
