"""
tests/test_phase1_download_baseline.py
─────────────────────────────────────────
Section 1H — new test category #2: "download-baseline" (MPSAS_Phase1_
Developer_Guide.docx, Section 1H; MultiGate_Status_and_Roadmap.docx,
Phase 1, Step 4: "download-baseline (inbound throughput/concurrency
with the new download_pool, since none existed before)").

Every one of the roadmap's 8 pre-existing tests
(tests/test_throttle_monitor_section4b.py) is an OUTBOUND-shaped or
gate-math-only measurement — small-file burst, huge single payload,
mixed workload, low/high-spec, fleet thundering-herd, fault injection,
clock skew. None of them ever measured inbound throughput or
concurrency, because before Section 1F there was no inbound concurrency
ceiling to measure against (apply_ops.py:256's bare, unbounded
threading.Thread had no "current_limit" — a baseline against an
unbounded quantity is not a baseline). This file is the first one.

Unlike the pre-existing 8-test file (which mostly simulates Gate
objects directly, since the real reference-hardware run is a separate,
manual step — see that file's own docstring), this file drives the
REAL inbound pipeline end to end: apply_ops._apply_create_file() ->
_apply_create_file_body() -> DOWNLOAD_POOL.submit() ->
_download_file_chunks(), against a real, test-local ElasticWorkerPool,
with only the Drive network call and Firebase writes faked out (same
harness shape as tests/test_apply_ops_section1f.py). That's possible
here in a way it wasn't for the outbound 8-test file's tests 1/4/5
because Phase 1 is precisely what gave this path a real, resizable
concurrency primitive to drive a baseline measurement against.

Three tests:
  1. test_baseline_at_fixed_limits — measures achieved concurrent-
     download throughput (files/sec) at three different DOWNLOAD_POOL
     limits (1, 4, 12) with a fixed simulated per-chunk network delay,
     and asserts throughput scales up materially as the limit grows —
     the basic shape any future Phase 2 "is a dedicated inbound gate
     worth it" decision (roadmap Phase 2, Step 5) will want data for.
  2. test_concurrency_matches_limit_not_file_count — confirms the
     number of files queued has no bearing on how many run
     concurrently; only the pool's current_limit does (the actual
     "inbound now has a ceiling" property, measured under a bigger
     batch than Section 1F's own 9-file check).
  3. test_baseline_recorded_for_regression_history — runs one full
     baseline pass and appends it to
     logs/section4b_test_results.jsonl (the guide's own "these should
     become a permanent regression suite" convention, extended here to
     the inbound side for the first time) as
     "9_download_baseline", so future Phase 1/2 changes have a number
     to compare against — same "simulation proxy, needs real hardware
     confirmation" honesty note the existing 8 tests already use,
     since this in-process harness fakes the Drive network call the
     same way tests 1/2/4/5 fake real transfer speed.

Standalone script (no pytest dependency), same convention as every
other file in this series:
    python tests/test_phase1_download_baseline.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import hashlib
import json
import shutil
import sys
import tempfile
import threading
import time
import uuid as uuid_mod
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import Gate                                     # noqa: E402
from sync_engine import state, apply_ops                              # noqa: E402
from sync_engine.thread_registry import ThreadRegistry                # noqa: E402
from sync_engine.worker_pool import ElasticWorkerPool                 # noqa: E402

RESULTS_LOG = Path(__file__).resolve().parent.parent / "logs" / "section4b_test_results.jsonl"
RESULTS_LOG.parent.mkdir(parents=True, exist_ok=True)


def _record(name: str, passed: bool, metrics: dict):
    entry = {"test": name, "passed": passed, "timestamp": time.time(), "metrics": metrics}
    with open(RESULTS_LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")
    print(f"{'PASS' if passed else 'FAIL'} — {name} — {metrics}")


# ──────────────────────────────────────────────────────────────────────
# Harness — same shape as tests/test_apply_ops_section1f.py's own
# _FakeFile / _install_fake_environment / _ConcurrencyProbe, reused here
# rather than imported (each file in this series stays standalone).
# ──────────────────────────────────────────────────────────────────────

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
    def __init__(self, tmpdir: Path, name: str):
        self.file_uuid = str(uuid_mod.uuid4())
        self.content = f"contents-of-{name}".encode() * 8
        self.chunk_hash = hashlib.sha256(self.content).hexdigest()
        self.local_path = tmpdir / name
        self.gdrive_id = f"gdrive-{self.file_uuid}"
        self.meta = {
            "name": name, "size_bytes": len(self.content), "parent_id": "root",
            "checksum": self.chunk_hash, "total_chunks": 1,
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


def _install_fake_environment(files, project, chunk_delay, probe=None, on_done=None):
    by_gdrive_id = {f.gdrive_id: f for f in files}
    by_uuid = {f.file_uuid: f for f in files}
    fake_inv = {"files": {}, "folders": {}}

    originals = {
        "get_drive_service":            apply_ops.get_drive_service,
        "drive_download_chunk":         apply_ops.drive_download_chunk,
        "get_local_inventory":          apply_ops.get_local_inventory,
        "save_local_inventory":         apply_ops.save_local_inventory,
        "_uuid_to_local_path_from_inv": apply_ops._uuid_to_local_path_from_inv,
        "mark_transfer_server_done":    apply_ops.mark_transfer_server_done,
    }

    def _fake_download_chunk(service, gdrive_id):
        if probe is not None:
            probe.enter()
        try:
            time.sleep(chunk_delay)   # stands in for real network transit
            return by_gdrive_id[gdrive_id].content
        finally:
            if probe is not None:
                probe.exit()

    def _fake_mark_done(proj, file_uuid, server):
        if on_done is not None:
            on_done(file_uuid)

    apply_ops.get_drive_service = lambda: "fake-drive-service"
    apply_ops.drive_download_chunk = _fake_download_chunk
    apply_ops.get_local_inventory = lambda proj: fake_inv
    apply_ops.save_local_inventory = lambda proj, inv: None
    apply_ops._uuid_to_local_path_from_inv = lambda proj, uid, inv: by_uuid[uid].local_path
    apply_ops.mark_transfer_server_done = _fake_mark_done

    state.PROJECT_SYNC_STATE[project] = {
        "transfer": {
            f.file_uuid: {"chunks": {"0": {"status": "READY", "gdrive_id": f.gdrive_id,
                                            "hash": f.chunk_hash}}}
            for f in files
        }
    }
    return originals


def _restore(originals):
    for name, value in originals.items():
        setattr(apply_ops, name, value)


def _run_batch(n_files, pool_limit, chunk_delay, project):
    """Dispatches n_files real inbound creates through a fresh, test-local
    DOWNLOAD_POOL sized to pool_limit, waits for all to complete, and
    returns (elapsed_seconds, files_per_second, max_concurrent)."""
    tmpdir = Path(tempfile.mkdtemp())
    real_pool = apply_ops.DOWNLOAD_POOL
    registry = ThreadRegistry()
    pool = ElasticWorkerPool(f"baseline_pool_{pool_limit}", pool_limit, registry=registry)
    apply_ops.DOWNLOAD_POOL = pool
    done = set()
    done_lock = threading.Lock()

    def _on_done(file_uuid):
        with done_lock:
            done.add(file_uuid)

    try:
        files = [_FakeFile(tmpdir, f"baseline_{i}.bin") for i in range(n_files)]
        probe = _ConcurrencyProbe()
        originals = _install_fake_environment(files, project, chunk_delay, probe, _on_done)
        try:
            t0 = time.monotonic()
            for i, f in enumerate(files):
                apply_ops._apply_create_file(project, f.file_uuid, f.meta, gsid=f"baseline-gsid-{i:05d}")
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline and len(done) < n_files:
                time.sleep(0.02)
            elapsed = time.monotonic() - t0
        finally:
            _restore(originals)
            for f in files:
                apply_ops._finish_apply(f.file_uuid)
                state.clear_ready_event(f.file_uuid)
            state.PROJECT_SYNC_STATE.pop(project, None)

        completed = len(done)
        fps = completed / elapsed if elapsed > 0 else 0.0
        return elapsed, fps, probe.max_active, completed
    finally:
        apply_ops.DOWNLOAD_POOL = real_pool
        shutil.rmtree(tmpdir, ignore_errors=True)


# ══════════════════════════════════════════════════════════════════════════
# 1. Throughput scales materially with DOWNLOAD_POOL's limit
# ══════════════════════════════════════════════════════════════════════════

def test_baseline_at_fixed_limits():
    _fresh_gates()
    project = "TestProject-1H-baseline-scaling"
    # A larger batch than the concurrency-ceiling test below — enough
    # files per worker that persistent-worker spawn-up overhead (each
    # ElasticWorkerPool construction starts N fresh OS threads) is
    # amortized away and the measurement reflects steady-state
    # throughput, not startup noise.
    n_files = 90
    chunk_delay = 0.03
    results = {}
    for limit in (1, 4, 12):
        elapsed, fps, max_active, completed = _run_batch(n_files, limit, chunk_delay, project)
        results[limit] = {"elapsed_s": round(elapsed, 3), "files_per_sec": round(fps, 2),
                           "max_concurrent": max_active, "completed": completed}

    assert results[1]["completed"] == n_files
    assert results[4]["completed"] == n_files
    assert results[12]["completed"] == n_files

    # Throughput at limit=12 must materially beat limit=1 — compared
    # directly across the full spread rather than chained step-to-step,
    # since a small/medium step (1->4) is the one most exposed to
    # thread-spawn startup noise; the top-to-bottom comparison is the
    # stable, meaningful signal for "does concurrency actually help
    # inbound throughput" (the question Phase 2, Step 5 needs an
    # answer to).
    passed = results[12]["files_per_sec"] >= results[1]["files_per_sec"] * 3.0
    _record("9_download_baseline_scaling", passed, {
        "n_files": n_files, "simulated_chunk_delay_s": chunk_delay,
        "by_pool_limit": {str(k): v for k, v in results.items()},
        "note": "simulation proxy (in-process fake network delay) — MUST also be "
                "confirmed against real Drive download throughput on reference "
                "hardware before Phase 2, Step 5 (dedicated inbound Gate decision) "
                "is made from this data, per the roadmap's own 'once real data "
                "exists from Phase 1's download-side baseline' wording",
    })
    assert passed, (
        f"expected throughput at limit=12 to materially beat limit=1, "
        f"got {results}")


# ══════════════════════════════════════════════════════════════════════════
# 2. Concurrency is bounded by the pool's limit, not by how many files
#    were queued at once — exercised at a larger scale than Section 1F's
#    own 9-file check (roadmap's own "since none existed before" gap).
# ══════════════════════════════════════════════════════════════════════════

def test_concurrency_matches_limit_not_file_count():
    _fresh_gates()
    project = "TestProject-1H-baseline-concurrency"
    limit = 6
    n_files = 40   # well beyond Section 1F's own 9-file concurrency check
    elapsed, fps, max_active, completed = _run_batch(n_files, limit, 0.02, project)

    passed = completed == n_files and max_active <= limit and max_active >= max(2, limit - 1)
    _record("9_download_baseline_concurrency_ceiling", passed, {
        "n_files": n_files, "pool_limit": limit, "max_concurrent_observed": max_active,
        "completed": completed, "files_per_sec": round(fps, 2),
        "note": "40 concurrent inbound creates against a pool limit of 6 — confirms the "
                "ceiling holds even well beyond the 9-file batch Section 1F's own "
                "acceptance test used",
    })
    assert completed == n_files, f"expected all {n_files} downloads to complete, got {completed}"
    assert max_active <= limit, (
        f"observed {max_active} concurrent downloads with pool limit={limit} — "
        f"the ceiling must never be exceeded regardless of batch size")


# ══════════════════════════════════════════════════════════════════════════
# 3. Record one baseline pass for the permanent regression history
# ══════════════════════════════════════════════════════════════════════════

def test_baseline_recorded_for_regression_history():
    """Guide 4B.1's own convention, extended here to the inbound side:
    log a single representative baseline run (a middling pool limit, a
    realistic file count) so future Phase 1/2 changes to DOWNLOAD_POOL
    have a comparable number in logs/section4b_test_results.jsonl, the
    same file the pre-existing 8-test protocol already writes to."""
    _fresh_gates()
    project = "TestProject-1H-baseline-record"
    limit, n_files, chunk_delay = 5, 30, 0.025
    elapsed, fps, max_active, completed = _run_batch(n_files, limit, chunk_delay, project)

    passed = completed == n_files and max_active <= limit
    _record("10_download_baseline", passed, {
        "pool_limit": limit, "n_files": n_files, "elapsed_s": round(elapsed, 3),
        "files_per_sec": round(fps, 2), "max_concurrent": max_active, "completed": completed,
        "note": "simulation proxy — first-ever recorded inbound throughput/concurrency "
                "baseline (none existed before Phase 1, per roadmap Part 3 / Phase 2 Step "
                "5). MUST also be captured from a real DOWNLOAD_POOL run against real "
                "Drive downloads on reference hardware (same caveat as tests 1/2/4/5 in "
                "test_throttle_monitor_section4b.py) before Phase 2 decides whether "
                "inbound needs its own dedicated AIMD Gate.",
    })
    assert passed, f"baseline recording run itself failed its own sanity check: completed={completed}, max_active={max_active}"


TESTS = [
    test_baseline_at_fixed_limits,
    test_concurrency_matches_limit_not_file_count,
    test_baseline_recorded_for_regression_history,
]


if __name__ == "__main__":
    failures = 0
    for test in TESTS:
        try:
            test()
            print(f"PASS: {test.__name__}")
        except AssertionError as e:
            failures += 1
            print(f"FAIL: {test.__name__}: {e}")
        except Exception as e:  # pragma: no cover
            failures += 1
            print(f"ERROR: {test.__name__}: {e!r}")
    print(f"\n{len(TESTS) - failures}/{len(TESTS)} passed")
    sys.exit(1 if failures else 0)
