"""
tests/test_apply_ops_section1f.py
──────────────────────────────────
Acceptance tests for MultiGate Phase 1, Section 1F — inbound download_pool
cutover (MPSAS_Phase1_Developer_Guide.docx, Section 1F).

Per the guide's Acceptance Check for this section:
  - tests/test_apply_ops_section6c.py passes unmodified (checked
    separately — re-run that file directly, this one doesn't duplicate it).
  - "New minimal test: fire more concurrent inbound creates than the
    pool's initial limit and confirm active concurrent downloads never
    exceed that limit (this is the test that did not exist before Phase
    1 — today's code has no ceiling to test against)." That's
    test_concurrency_bounded_by_download_pool_limit below.

Also covers the two things the guide calls out as "must not change"
for this section:
  - the bare threading.Thread(...) dispatch is genuinely gone, not just
    unused (test_dispatch_uses_pool_submit_not_bare_thread)
  - get_or_create_ready_event(file_uuid) still runs BEFORE the download
    work is scheduled — Surgery 1's ordering guarantee, which the guide
    explicitly warns "a pool queueing delay must not reopen"
    (test_ready_event_created_before_pool_submit)

Same conventions as tests/test_apply_ops_section6c.py and
tests/test_sync_ops_section1e.py: real sync_engine.apply_ops module with
targeted attributes monkeypatched at the module level (get_drive_service,
drive_download_chunk, get_local_inventory, save_local_inventory,
_uuid_to_local_path_from_inv, mark_transfer_server_done, DOWNLOAD_POOL
itself), real Gate objects installed into state.LOCAL_GATES, and a real
(test-local) ElasticWorkerPool + ThreadRegistry so pool state never
leaks into the shared process-wide instances apply_ops.py constructs at
import time.

Standalone script (no pytest dependency) — run with:
    python tests/test_apply_ops_section1f.py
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
    """Real Gate objects installed into state.LOCAL_GATES, same
    convention as test_apply_ops_section6c.py's own helper — so
    report_chunk_result() calls made by a real _download_file_chunks
    run actually land somewhere inspectable."""
    gates = {
        "bandwidth": Gate("bandwidth", floor=1.0, safety_ceiling=64.0, window_size=64),
        "disk_io":   Gate("disk_io", floor=1.0, safety_ceiling=64.0, window_size=64),
        "admission": Gate("admission", floor=4.0, safety_ceiling=32.0, window_size=64),
    }
    state.LOCAL_GATES.clear()
    state.LOCAL_GATES.update(gates)
    return gates


class _FakeFile:
    """One synthetic single-chunk inbound file: everything
    _apply_create_file_body / _download_file_chunks needs to run for
    real, without touching Drive or a real project inventory."""

    def __init__(self, tmpdir: Path, name: str):
        self.file_uuid = str(uuid_mod.uuid4())
        self.content = f"contents-of-{name}".encode() * 8
        self.chunk_hash = hashlib.sha256(self.content).hexdigest()
        self.whole_file_hash = self.chunk_hash  # single chunk == whole file
        self.local_path = tmpdir / name
        self.gdrive_id = f"gdrive-{self.file_uuid}"
        self.meta = {
            "name": name,
            "size_bytes": len(self.content),
            "parent_id": "root",  # skip the folder-ready-event wait entirely
            "checksum": self.whole_file_hash,
            "total_chunks": 1,
        }


def _install_fake_environment(tmpdir: Path, files: list, project: str,
                               concurrency_probe=None, on_download_done=None):
    """Monkeypatches apply_ops' module-level names so _apply_create_file
    -> _apply_create_file_body -> DOWNLOAD_POOL.submit(_download_file_chunks)
    runs for real against synthetic data instead of Drive/a real project.

    Returns a dict of the original values so the caller can restore them
    in a `finally` block (same restore-in-finally discipline every other
    test file in this suite already uses for apply_ops.get_drive_service
    etc.).
    """
    originals = {
        "get_drive_service": apply_ops.get_drive_service,
        "drive_download_chunk": apply_ops.drive_download_chunk,
        "get_local_inventory": apply_ops.get_local_inventory,
        "save_local_inventory": apply_ops.save_local_inventory,
        "_uuid_to_local_path_from_inv": apply_ops._uuid_to_local_path_from_inv,
        "mark_transfer_server_done": apply_ops.mark_transfer_server_done,
    }

    by_gdrive_id = {f.gdrive_id: f for f in files}
    by_uuid = {f.file_uuid: f for f in files}
    fake_inv = {"files": {}, "folders": {}}

    def fake_get_local_inventory(proj):
        return fake_inv

    def fake_save_local_inventory(proj, inv):
        pass

    def fake_uuid_to_local_path_from_inv(proj, uid, inv):
        return by_uuid[uid].local_path

    def fake_get_drive_service():
        return "fake-drive-service"

    def fake_download_chunk(service, gdrive_id):
        if concurrency_probe is not None:
            concurrency_probe.enter()
        try:
            time.sleep(0.12)  # force real overlap between concurrent downloads
            return by_gdrive_id[gdrive_id].content
        finally:
            if concurrency_probe is not None:
                concurrency_probe.exit()

    def fake_mark_transfer_server_done(proj, file_uuid, server):
        if on_download_done is not None:
            on_download_done(file_uuid)

    apply_ops.get_drive_service = fake_get_drive_service
    apply_ops.drive_download_chunk = fake_download_chunk
    apply_ops.get_local_inventory = fake_get_local_inventory
    apply_ops.save_local_inventory = fake_save_local_inventory
    apply_ops._uuid_to_local_path_from_inv = fake_uuid_to_local_path_from_inv
    apply_ops.mark_transfer_server_done = fake_mark_transfer_server_done

    # Populate PROJECT_SYNC_STATE's transfer entry for every file, exactly
    # the shape _download_file_chunks' own scan loop reads (see that
    # function: transfer_root[file_uuid]["chunks"][idx_str]).
    state.PROJECT_SYNC_STATE[project] = {
        "transfer": {
            f.file_uuid: {
                "chunks": {
                    "0": {"status": "READY", "gdrive_id": f.gdrive_id, "hash": f.chunk_hash}
                }
            }
            for f in files
        }
    }

    return originals


def _restore(originals: dict):
    for name, value in originals.items():
        setattr(apply_ops, name, value)


class _ConcurrencyProbe:
    """Tracks the live count of fake_download_chunk calls in flight and
    the high-water mark ever observed — the actual assertion Section
    1F's Acceptance Check requires."""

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


# ══════════════════════════════════════════════════════════════════════════
# 1. The bare threading.Thread(...) dispatch is genuinely gone
# ══════════════════════════════════════════════════════════════════════════

def test_dispatch_uses_pool_submit_not_bare_thread():
    """The old per-file threading.Thread(target=_download_file_chunks,
    ...).start() call site must be gone, not merely unreachable — a spy
    installed in place of DOWNLOAD_POOL receives exactly one submit()
    call, with _download_file_chunks as the target and the same
    positional args the pre-1F threading.Thread call used to pass, and
    threading.Thread itself is never invoked by _apply_create_file_body
    for this purpose."""
    gates = _fresh_gates()
    tmpdir = Path(tempfile.mkdtemp())
    project = "TestProject-1F-dispatch"
    try:
        f = _FakeFile(tmpdir, "single_chunk.bin")
        originals = _install_fake_environment(tmpdir, [f], project)

        submit_calls = []

        class _SpyPool:
            current_limit = 4

            def submit(self, fn, *args, **kwargs):
                submit_calls.append((fn, args, kwargs))

        real_pool = apply_ops.DOWNLOAD_POOL
        apply_ops.DOWNLOAD_POOL = _SpyPool()

        real_thread_init = threading.Thread.__init__
        thread_spawned_for_download = {"flag": False}

        def _spy_thread_init(self, *args, target=None, **kwargs):
            if target is apply_ops._download_file_chunks:
                thread_spawned_for_download["flag"] = True
            return real_thread_init(self, *args, target=target, **kwargs)

        threading.Thread.__init__ = _spy_thread_init
        try:
            apply_ops._apply_create_file(project, f.file_uuid, f.meta, gsid="gsid-0001")
        finally:
            threading.Thread.__init__ = real_thread_init
            apply_ops.DOWNLOAD_POOL = real_pool
            _restore(originals)

        assert not thread_spawned_for_download["flag"], (
            "a raw threading.Thread(target=_download_file_chunks, ...) was "
            "still constructed — the Section 1F cutover must remove this "
            "call site entirely, not just add a parallel pooled path")
        assert len(submit_calls) == 1, (
            f"expected exactly 1 DOWNLOAD_POOL.submit() call, got {len(submit_calls)}")
        fn, args, kwargs = submit_calls[0]
        assert fn is apply_ops._download_file_chunks, (
            f"submit()'s target should be _download_file_chunks, got {fn!r}")
        assert args[0] == project and args[1] == f.file_uuid, (
            "submit() args should lead with (project, file_uuid, ...) — "
            f"got {args[:2]!r}")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
        apply_ops._finish_apply(f.file_uuid)
        state.clear_ready_event(f.file_uuid)
        state.PROJECT_SYNC_STATE.pop(project, None)


# ══════════════════════════════════════════════════════════════════════════
# 2. Ready-event ordering guarantee (Surgery 1) survives the pool cutover
# ══════════════════════════════════════════════════════════════════════════

def test_ready_event_created_before_pool_submit():
    """get_or_create_ready_event(file_uuid) must still run BEFORE
    DOWNLOAD_POOL.submit() is called — the guide's explicit warning: "a
    pool queueing delay must not reopen that race." Verified by
    recording the call order of both operations into a shared list."""
    gates = _fresh_gates()
    tmpdir = Path(tempfile.mkdtemp())
    project = "TestProject-1F-ordering"
    try:
        f = _FakeFile(tmpdir, "ordering_check.bin")
        originals = _install_fake_environment(tmpdir, [f], project)

        call_order = []
        real_get_or_create_ready_event = apply_ops.get_or_create_ready_event

        def _spy_get_or_create_ready_event(file_uuid):
            call_order.append("ready_event")
            return real_get_or_create_ready_event(file_uuid)

        class _SpyPool:
            current_limit = 4

            def submit(self, fn, *args, **kwargs):
                call_order.append("submit")

        real_pool = apply_ops.DOWNLOAD_POOL
        apply_ops.get_or_create_ready_event = _spy_get_or_create_ready_event
        apply_ops.DOWNLOAD_POOL = _SpyPool()
        try:
            apply_ops._apply_create_file(project, f.file_uuid, f.meta, gsid="gsid-0002")
        finally:
            apply_ops.get_or_create_ready_event = real_get_or_create_ready_event
            apply_ops.DOWNLOAD_POOL = real_pool
            _restore(originals)

        assert call_order == ["ready_event", "submit"], (
            f"expected get_or_create_ready_event() before submit(), "
            f"got order={call_order}")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
        apply_ops._finish_apply(f.file_uuid)
        state.clear_ready_event(f.file_uuid)
        state.PROJECT_SYNC_STATE.pop(project, None)


# ══════════════════════════════════════════════════════════════════════════
# 3. The guide's own required new test: concurrency bounded by the pool
# ══════════════════════════════════════════════════════════════════════════

def test_concurrency_bounded_by_download_pool_limit():
    """Section 1F Acceptance Check, verbatim: "fire more concurrent
    inbound creates than the pool's initial limit and confirm active
    concurrent downloads never exceed that limit." Drives the real
    _apply_create_file -> _apply_create_file_body -> DOWNLOAD_POOL.submit
    -> _download_file_chunks path end to end for N files against a
    real, test-local ElasticWorkerPool resized to a small limit — this
    is the test that had nothing to assert against before Section 1F,
    since pre-1F apply_ops.py had no ceiling at all."""
    gates = _fresh_gates()
    tmpdir = Path(tempfile.mkdtemp())
    project = "TestProject-1F-concurrency"
    limit = 3
    n_files = 9  # comfortably more than `limit`, per the guide's wording
    try:
        files = [_FakeFile(tmpdir, f"file_{i}.bin") for i in range(n_files)]
        probe = _ConcurrencyProbe()
        done_uuids = set()
        done_lock = threading.Lock()

        def _on_done(file_uuid):
            with done_lock:
                done_uuids.add(file_uuid)

        originals = _install_fake_environment(
            tmpdir, files, project, concurrency_probe=probe, on_download_done=_on_done)

        test_registry = ThreadRegistry()
        test_pool = ElasticWorkerPool("test_download_pool", limit, registry=test_registry)
        real_pool = apply_ops.DOWNLOAD_POOL
        apply_ops.DOWNLOAD_POOL = test_pool
        try:
            for i, f in enumerate(files):
                apply_ops._apply_create_file(project, f.file_uuid, f.meta, gsid=f"gsid-{i:04d}")

            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and len(done_uuids) < n_files:
                time.sleep(0.05)
        finally:
            apply_ops.DOWNLOAD_POOL = real_pool
            _restore(originals)

        assert len(done_uuids) == n_files, (
            f"expected all {n_files} downloads to complete, only "
            f"{len(done_uuids)} reported done within the test deadline")
        assert probe.max_active <= limit, (
            f"observed {probe.max_active} concurrent downloads with "
            f"download_pool limit={limit} — the pool must never let "
            f"more than `limit` downloads run at once")
        assert probe.max_active > 1, (
            f"observed max_active={probe.max_active} — concurrency was "
            f"never genuinely exercised, so the <= limit assertion above "
            f"would be vacuous. Increase n_files or the fake sleep if "
            f"this fires.")

        for f in files:
            written = f.local_path.read_bytes() if f.local_path.exists() else b""
            assert written == f.content, (
                f"{f.local_path.name}: downloaded content does not match "
                f"what was submitted — checksum path may not have completed")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
        for f in files:
            apply_ops._finish_apply(f.file_uuid)
            state.clear_ready_event(f.file_uuid)
        state.PROJECT_SYNC_STATE.pop(project, None)


TESTS = [
    test_dispatch_uses_pool_submit_not_bare_thread,
    test_ready_event_created_before_pool_submit,
    test_concurrency_bounded_by_download_pool_limit,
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
