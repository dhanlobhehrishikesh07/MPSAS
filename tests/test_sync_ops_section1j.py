"""
tests/test_sync_ops_section1j.py
──────────────────────────────────
Acceptance test for MultiGate Phase 1, Section 1J (all subsections
1J-1..1J-3 combined) — outbound SYNC_DISPATCH_POOL (post-1E correction,
the file-level mirror of Section 1I's chunk-level fix).

Why this file exists: Section 1E only ever bounded dispatch INSIDE
_upload_file_chunks() (the chunk level, via TRANSFER_SEMAPHORE /
LARGE_PAYLOAD_SEMAPHORE). It never touched sync_create_file(), which
through pre-1J code still spawned a raw, unbounded threading.Thread per
file — zero pool, zero registry entry, zero gate
(MPSAS_Phase1_DevGuide_Section1J_Addendum.docx §1.1). This test is the
one that would have caught that: fire N concurrent sync_create_file()
calls, N > SYNC_DISPATCH_POOL's initial limit, and confirm observed
file-level dispatch concurrency never exceeds the pool's current_limit.

Per the Addendum §3 / Subsections doc §"1J-4": this test must FAIL
against pre-1J code (unbounded thread count, scaling 1:1 with N) and
PASS against the 1J-1..3 code — the same before/after proof-of-concept
discipline used for Section 1I. See also the combined-run checks this
subsection specifies: test_sync_ops_section1e.py and
test_concurrency_fix.py must still pass unmodified alongside this file,
and a grep for a live "threading.Thread(" call site in sync_ops.py must
come back empty.

Same conventions as tests/test_apply_ops_section1i.py: standalone
script (no pytest dependency), real sync_engine.sync_ops module with
targeted attributes monkeypatched, a real (test-local) ElasticWorkerPool
+ ThreadRegistry so pool state never leaks into the shared process-wide
SYNC_DISPATCH_POOL sync_ops.py/state.py construct at import time.

Run with:
    python tests/test_sync_ops_section1j.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine import state, sync_ops                      # noqa: E402
from sync_engine.thread_registry import ThreadRegistry        # noqa: E402
from sync_engine.worker_pool import ElasticWorkerPool          # noqa: E402


class _ConcurrencyProbe:
    def __init__(self):
        self._lock = threading.Lock()
        self._active = 0
        self.max_active = 0
        self.calls = 0

    def enter(self):
        with self._lock:
            self._active += 1
            self.calls += 1
            self.max_active = max(self.max_active, self._active)

    def exit(self):
        with self._lock:
            self._active -= 1


def _install_fake_environment(probe: _ConcurrencyProbe):
    """Replace _upload_file_chunks itself with a fake that just measures
    concurrency and sleeps — this isolates FILE-level dispatch (what 1J
    fixes) from chunk-level dispatch (what 1E already fixed and this
    session must not touch). sync_create_file() resolves the name
    `_upload_file_chunks` from the module globals at call time (it is a
    bare name reference, not bound at import), so patching
    sync_ops._upload_file_chunks here is picked up by every subsequent
    sync_create_file() call without needing to touch sync_create_file()
    itself.
    """
    originals = {
        "_upload_file_chunks": sync_ops._upload_file_chunks,
    }

    def fake_upload_file_chunks(project, file_uuid, local_path, total_chunks,
                                 file_meta, path_key=None):
        probe.enter()
        try:
            # Deliberately much longer than the dispatch interval so
            # overlap, if the gate is broken, is unmissable rather than
            # a timing fluke — same margin convention as
            # test_apply_ops_section1i.py's fake_download_chunk.
            time.sleep(0.15)
        finally:
            probe.exit()
            # FIX 10: real _upload_file_chunks owns clearing the
            # in-flight sender mark in its own try/finally on every
            # exit path — the fake must preserve that contract or a
            # second sync_create_file() call for the same path_key
            # would be silently skipped forever.
            state._unmark_sender_uploading(path_key or str(local_path).lower())

    sync_ops._upload_file_chunks = fake_upload_file_chunks
    return originals


def _restore(originals: dict):
    for name, value in originals.items():
        setattr(sync_ops, name, value)


# ══════════════════════════════════════════════════════════════════════════
# 1. The bare threading.Thread( call site is genuinely gone
# ══════════════════════════════════════════════════════════════════════════

def test_no_bare_thread_call_site_in_sync_ops():
    """The literal pre-1J bug: sync_create_file() spawned a raw
    threading.Thread(...).start() per file, unguarded by any pool or
    gate. Grep the module source for a live call site — comments
    describing the old, removed behavior are fine, an actual
    `threading.Thread(` call is not."""
    src_path = Path(sync_ops.__file__)
    live_call_sites = []
    for lineno, line in enumerate(src_path.read_text().splitlines(), start=1):
        stripped = line.strip()
        if "threading.Thread(" in line and not stripped.startswith("#"):
            # Allow the string to appear inside an inline comment on an
            # otherwise-code line only if it's clearly commentary (this
            # file's own docstrings mention it deliberately) — a real
            # call site is a bare, uncommented statement invoking it.
            code_part = line.split("#", 1)[0]
            if "threading.Thread(" in code_part:
                live_call_sites.append((lineno, line))
    assert not live_call_sites, (
        f"sync_ops.py still has a live threading.Thread( call site: "
        f"{live_call_sites} — Section 1J's cutover to "
        f"SYNC_DISPATCH_POOL.submit() should have removed this")

    grep = subprocess.run(
        ["grep", "-n", "SYNC_DISPATCH_POOL.submit(", str(src_path)],
        capture_output=True, text=True)
    assert grep.stdout.strip(), (
        "sync_ops.py should have a live SYNC_DISPATCH_POOL.submit() call "
        "site — the replacement for the removed threading.Thread(...) call")


# ══════════════════════════════════════════════════════════════════════════
# 2. The actual bug: file-level dispatch concurrency, bounded by the pool
# ══════════════════════════════════════════════════════════════════════════

def test_file_dispatch_concurrency_bounded_by_sync_dispatch_pool_limit():
    """Fire N concurrent sync_create_file() calls, N > SYNC_DISPATCH_POOL's
    (test) limit, against a temp directory of small files, and confirm
    observed concurrent _upload_file_chunks executions never exceed that
    limit at any sampled instant.

    Against pre-1J code (a bare threading.Thread(...).start() per file),
    this would observe max_active == N regardless of any "limit" passed
    here, since nothing bounds it. Against 1J-1..3 code, routed through
    SYNC_DISPATCH_POOL.submit(), max_active must stay <= limit.
    """
    tmpdir = Path(tempfile.mkdtemp())
    project = "TestProject-1J-file-concurrency"
    limit = 3
    n_files = 10  # comfortably more than `limit` so this can't pass by accident

    probe = _ConcurrencyProbe()
    originals = _install_fake_environment(probe)

    test_registry = ThreadRegistry()
    test_pool = ElasticWorkerPool("test_sync_dispatch_pool", limit,
                                   registry=test_registry)
    real_pool = sync_ops.SYNC_DISPATCH_POOL
    sync_ops.SYNC_DISPATCH_POOL = test_pool

    # At least one other device must be registered, or sync_create_file()
    # takes the inventory-only fast path and never dispatches at all
    # (the "len(LIVE_STATE['registered']) > 0" branch, FIX 6).
    real_registered = state.LIVE_STATE["registered"]
    state.LIVE_STATE["registered"] = ["other-device-1"]

    file_uuids = []
    try:
        paths = []
        for i in range(n_files):
            p = tmpdir / f"file_{i}.bin"
            p.write_bytes(b"x" * 16)
            paths.append(p)

        for p in paths:
            file_uuids.append(
                sync_ops.sync_create_file(project, p, parent_uuid="root"))

        # Poll until every dispatched fake upload has run, or time out.
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and probe.calls < n_files:
            time.sleep(0.05)
    finally:
        sync_ops.SYNC_DISPATCH_POOL = real_pool
        state.LIVE_STATE["registered"] = real_registered
        _restore(originals)
        shutil.rmtree(tmpdir, ignore_errors=True)

    assert probe.calls == n_files, (
        f"expected {n_files} dispatched uploads, observed {probe.calls} — "
        f"not every sync_create_file() call reached _upload_file_chunks "
        f"within the test deadline")
    assert all(file_uuids), "sync_create_file() returned an empty uuid for at least one file"

    assert probe.max_active <= limit, (
        f"observed {probe.max_active} concurrent file-level dispatches "
        f"with SYNC_DISPATCH_POOL limit={limit} — file dispatch must be "
        f"bounded by SYNC_DISPATCH_POOL, not unbounded per-file thread "
        f"spawn")
    assert probe.max_active > 1, (
        f"observed max_active={probe.max_active} — concurrency was never "
        f"genuinely exercised, so the <= limit assertion above would be "
        f"vacuous. Increase n_files or the fake sleep if this fires.")


# ══════════════════════════════════════════════════════════════════════════
# 3. resize_sync_dispatch_pool() contract
# ══════════════════════════════════════════════════════════════════════════

def test_resize_sync_dispatch_pool_matches_established_contract():
    """Same "returns new limit, never below 1" contract every other
    resize_*() function in this codebase already guarantees
    (resize_transfer_semaphore, resize_large_payload_semaphore,
    resize_download_pool, resize_download_chunk_pool)."""
    real_pool = state.SYNC_DISPATCH_POOL
    test_registry = ThreadRegistry()
    state.SYNC_DISPATCH_POOL = ElasticWorkerPool(
        "test_sync_dispatch_pool", 4, registry=test_registry)
    try:
        assert state.resize_sync_dispatch_pool(9) == 9
        assert state.SYNC_DISPATCH_POOL.current_limit == 9
        assert state.resize_sync_dispatch_pool(0) == 1, (
            "resize_sync_dispatch_pool(0) must clamp to 1, never resize "
            "the pool to 0 permits/workers")
        assert state.resize_sync_dispatch_pool(-5) == 1, (
            "a negative target must also clamp to 1")
    finally:
        state.SYNC_DISPATCH_POOL = real_pool


TESTS = [
    test_no_bare_thread_call_site_in_sync_ops,
    test_file_dispatch_concurrency_bounded_by_sync_dispatch_pool_limit,
    test_resize_sync_dispatch_pool_matches_established_contract,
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
