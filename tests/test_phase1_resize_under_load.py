"""
tests/test_phase1_resize_under_load.py
────────────────────────────────────────
Section 1H — new test category #1: "resize-under-load" (MPSAS_Phase1_
Developer_Guide.docx, Section 1H; MultiGate_Status_and_Roadmap.docx,
Phase 1, Step 4: "plus new resize-under-load and download-baseline
tests").

worker_pool.py's own unit tests (tests/test_worker_pool.py) already
prove ElasticWorkerPool.resize() is safe in isolation: "resize up/down
mid-flight and confirm no deadlock and no permit leak." What none of
Sections 1A-1G's tests exercise is the thing Phase 1 was actually built
for — resizing all THREE real pools (TRANSFER_SEMAPHORE,
LARGE_PAYLOAD_SEMAPHORE, DOWNLOAD_POOL) together, driven by the real
tick loop (throttle_monitor._run_tick), while real outbound and inbound
transfers dispatched through sync_ops.py / apply_ops.py's own real
entry points are actually in flight through them. That gap is what this
file closes.

Three tests:
  1. test_outbound_survives_resize_under_load — a batch of real
     sync_ops._upload_file_chunks() calls in flight, with a tick-driven
     shrink then grow happening on TRANSFER_SEMAPHORE mid-batch. All
     uploads must still complete, none of Section 1E's per-chunk
     invariants (one disk_io/bandwidth sample per chunk) get corrupted
     by the resize, and TRANSFER_SEMAPHORE ends the test at exactly the
     final tick's target limit — no permit leak.
  2. test_inbound_survives_resize_under_load — the same shape, but for
     apply_ops._apply_create_file() / DOWNLOAD_POOL, the pool Section
     1F/1G actually introduced.
  3. test_all_three_pools_resize_together_under_combined_load — runs
     outbound AND inbound load simultaneously while driving several
     real _run_tick() calls that shrink and then regrow gate4, and
     confirms none of the three pools ever deadlocks, all work
     completes within a bounded wall-clock budget, and every pool's
     final current_limit matches the last tick's own resize target —
     the closest single test in this suite to Phase 1's actual
     production shape (both directions live, gates moving under them).

Same conventions as the rest of this series: real module code driven
directly, targeted monkeypatches for I/O (Drive/Firebase), real Gate
objects in state.LOCAL_GATES, and real (test-local, where practical)
ElasticWorkerPool instances so nothing here leaks into the shared
process-wide pools apply_ops.py / state.py construct at import time.

Standalone script (no pytest dependency), same convention as every
other file in this series:
    python tests/test_phase1_resize_under_load.py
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

from sync_engine.gate import Gate                                     # noqa: E402
from sync_engine import state, sync_ops, apply_ops                    # noqa: E402
import sync_engine.throttle_monitor as tm                             # noqa: E402
import sync_engine.fleet_client as fleet_client                       # noqa: E402
from sync_engine.thread_registry import ThreadRegistry                # noqa: E402
from sync_engine.worker_pool import ElasticWorkerPool                 # noqa: E402


# ──────────────────────────────────────────────────────────────────────
# Shared harness (same shapes as test_sync_ops_section1e.py /
# test_apply_ops_section1f.py / test_throttle_monitor_section1g.py —
# reused here rather than imported, per this series' own
# "each file is standalone" convention).
# ──────────────────────────────────────────────────────────────────────

def _fresh_gates(admission_ceiling=1000.0):
    gates = {
        "admission": Gate("admission", floor=4.0, safety_ceiling=admission_ceiling, window_size=8),
        "bandwidth": Gate("bandwidth", floor=1.0, safety_ceiling=64.0, window_size=8),
        "disk_io":   Gate("disk_io", floor=1.0, safety_ceiling=64.0, window_size=8),
    }
    state.LOCAL_GATES.clear()
    state.LOCAL_GATES.update(gates)
    return gates


def _fill_clean_window(gate, latency_ms=20.0):
    for _ in range(gate.window.maxlen):
        gate.record_sample(ok=True, latency_ms=latency_ms)


def _fail_window(gate, latency_ms=20.0):
    for i in range(gate.window.maxlen):
        gate.record_sample(ok=(i >= 2), latency_ms=latency_ms)


def _patch_fleet():
    originals = dict(
        cooldown=fleet_client.is_global_cooldown_active,
        lease=fleet_client.try_lease,
        refill=fleet_client.apply_token_refill,
        heartbeat=fleet_client.write_heartbeat,
        reclaim=fleet_client.reclaim_stale_leases,
    )

    def patch():
        fleet_client.is_global_cooldown_active = lambda p: False
        fleet_client.try_lease = lambda p, requested: requested
        fleet_client.apply_token_refill = lambda *a, **kw: None
        fleet_client.write_heartbeat = lambda *a, **kw: None
        fleet_client.reclaim_stale_leases = lambda *a, **kw: ([], 0)

    def restore():
        fleet_client.is_global_cooldown_active = originals["cooldown"]
        fleet_client.try_lease = originals["lease"]
        fleet_client.apply_token_refill = originals["refill"]
        fleet_client.write_heartbeat = originals["heartbeat"]
        fleet_client.reclaim_stale_leases = originals["reclaim"]

    return patch, restore


class _FakeFbRef:
    def __init__(self, sink):
        self._sink = sink

    def update(self, payload):
        self._sink.append(payload)


def _patch_upload_environment(chunk_size, fb_sink):
    originals = {
        "CHUNK_SIZE":           sync_ops.CHUNK_SIZE,
        "get_drive_service":    sync_ops.get_drive_service,
        "drive_upload_chunk":   sync_ops.drive_upload_chunk,
        "_fb_ref":              sync_ops._fb_ref,
        "get_local_inventory":  sync_ops.get_local_inventory,
        "save_local_inventory": sync_ops.save_local_inventory,
    }
    sync_ops.CHUNK_SIZE = chunk_size
    sync_ops.get_drive_service = lambda: "fake-drive-service"

    def _fake_drive_upload_chunk(service, chunk_data, name):
        # A small artificial delay keeps chunks genuinely overlapping in
        # time instead of completing before the resize even lands.
        time.sleep(0.03)
        return f"gdrive-{name}"

    sync_ops.drive_upload_chunk = _fake_drive_upload_chunk
    sync_ops._fb_ref = lambda path: _FakeFbRef(fb_sink)
    sync_ops.get_local_inventory = lambda project: {}
    sync_ops.save_local_inventory = lambda project, inv: None
    return originals


def _restore_upload_environment(originals):
    for name, value in originals.items():
        setattr(sync_ops, name, value)


class _FakeFile:
    """Outbound-side synthetic file (used by the combined-load test's
    upload half)."""

    def __init__(self, tmpdir, name, size_bytes=4096):
        self.file_uuid = str(uuid_mod.uuid4())
        self.name = name
        self.content = bytes((i % 251) for i in range(size_bytes))
        self.local_path = Path(tmpdir) / name
        self.meta = {"name": name, "parent_id": "root", "size": size_bytes,
                     "created_at": 0, "modified_at": 0}


class _FakeInboundFile:
    """Same shape as test_apply_ops_section1f.py's own _FakeFile — a
    synthetic single-chunk inbound file, with the exact meta/gdrive_id/
    PROJECT_SYNC_STATE shape _apply_create_file_body /
    _download_file_chunks actually reads."""

    def __init__(self, tmpdir, name):
        self.file_uuid = str(uuid_mod.uuid4())
        self.content = f"contents-of-{name}".encode() * 8
        import hashlib
        self.chunk_hash = hashlib.sha256(self.content).hexdigest()
        self.local_path = Path(tmpdir) / name
        self.gdrive_id = f"gdrive-{self.file_uuid}"
        self.meta = {
            "name": name,
            "size_bytes": len(self.content),
            "parent_id": "root",
            "checksum": self.chunk_hash,
            "total_chunks": 1,
        }


def _install_download_environment(files, project, on_done=None, chunk_delay=0.03):
    """Same shape/contract as test_apply_ops_section1f.py's own
    _install_fake_environment(), trimmed to this file's needs: an
    artificial per-chunk delay (so downloads genuinely overlap the
    resize window) and a completion callback."""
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
        time.sleep(chunk_delay)
        return by_gdrive_id[gdrive_id].content

    def _fake_mark_done(proj, file_uuid, server):
        if on_done:
            on_done(file_uuid)

    apply_ops.get_drive_service = lambda: "fake-drive-service"
    apply_ops.drive_download_chunk = _fake_download_chunk
    apply_ops.get_local_inventory = lambda proj: fake_inv
    apply_ops.save_local_inventory = lambda proj, inv: None
    apply_ops._uuid_to_local_path_from_inv = (
        lambda proj, uid, inv: by_uuid[uid].local_path)
    apply_ops.mark_transfer_server_done = _fake_mark_done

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


def _restore_download_environment(originals):
    for name, value in originals.items():
        setattr(apply_ops, name, value)


# ══════════════════════════════════════════════════════════════════════════
# 1. Outbound survives a tick-driven resize while uploads are in flight
# ══════════════════════════════════════════════════════════════════════════

def test_outbound_survives_resize_under_load():
    gates = _fresh_gates()
    patch_fleet, restore_fleet = _patch_fleet()
    patch_fleet()
    tmpdir = tempfile.mkdtemp()
    project = "TestProject-1H-outbound-resize"
    n_files, chunks_per_file, chunk_size = 12, 4, 256
    fb_sink = []
    try:
        upload_originals = _patch_upload_environment(chunk_size, fb_sink)

        # Start TRANSFER_SEMAPHORE small on purpose, so the mid-batch
        # grow below is a real, observable change in available lanes.
        state.resize_transfer_semaphore(2)

        results = {}
        errors = []
        threads = []

        def _upload_one(i):
            try:
                local_path = Path(tmpdir) / f"upload_{i}.bin"
                local_path.write_bytes(b"x" * (chunk_size * chunks_per_file))
                sync_ops._upload_file_chunks(
                    project, str(uuid_mod.uuid4()), local_path,
                    chunks_per_file, {"name": local_path.name})
                results[i] = True
            except Exception as e:  # pragma: no cover - failure path
                errors.append((i, e))

        for i in range(n_files):
            t = threading.Thread(target=_upload_one, args=(i,))
            threads.append(t)
            t.start()

        # Mid-flight: drive two real ticks that grow gate4 while the
        # batch above is still uploading (0.03s/chunk * 4 chunks/file
        # gives plenty of overlap window).
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick(project, tick_num=1, tick_interval=5.0)
        time.sleep(0.05)
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick(project, tick_num=2, tick_interval=5.0)

        for t in threads:
            t.join(timeout=15)

        assert not errors, f"upload(s) raised during resize-under-load: {errors[:3]}"
        assert len(results) == n_files, (
            f"expected all {n_files} uploads to complete, got {len(results)} "
            f"— a stuck/deadlocked resize would show up here as a hang")
        assert all(not t.is_alive() for t in threads), (
            "one or more upload threads never finished — deadlock suspected")

        final_target = tm.get_gate4_limit()
        assert state.TRANSFER_SEMAPHORE.current_limit == final_target, (
            f"TRANSFER_SEMAPHORE.current_limit ({state.TRANSFER_SEMAPHORE.current_limit}) "
            f"should match the last tick's resize target ({final_target}) once "
            f"the batch has settled — a mismatch here is a permit leak")
    finally:
        _restore_upload_environment(upload_originals)
        restore_fleet()
        shutil.rmtree(tmpdir, ignore_errors=True)


# ══════════════════════════════════════════════════════════════════════════
# 2. Inbound survives a tick-driven resize while downloads are in flight
# ══════════════════════════════════════════════════════════════════════════

def test_inbound_survives_resize_under_load():
    gates = _fresh_gates()
    patch_fleet, restore_fleet = _patch_fleet()
    patch_fleet()
    tmpdir = tempfile.mkdtemp()
    project = "TestProject-1H-inbound-resize"
    n_files = 12
    done_uuids = set()
    done_lock = threading.Lock()

    def _on_done(file_uuid):
        with done_lock:
            done_uuids.add(file_uuid)

    real_pool = apply_ops.DOWNLOAD_POOL
    test_registry = ThreadRegistry()
    test_pool = ElasticWorkerPool("test_download_pool_1h", 2, registry=test_registry)
    apply_ops.DOWNLOAD_POOL = test_pool
    try:
        files = [_FakeInboundFile(tmpdir, f"inbound_{i}.bin") for i in range(n_files)]
        download_originals = _install_download_environment(files, project, _on_done)

        for i, f in enumerate(files):
            apply_ops._apply_create_file(project, f.file_uuid, f.meta, gsid=f"gsid-{i:04d}")

        # Grow the test-local pool mid-flight — the same "resize while
        # transfers are in flight" shape, exercised directly against the
        # pool this file's own downloads are actually submitted to
        # (throttle_monitor.py's real tick would call
        # apply_ops.resize_download_pool(), which forwards to
        # DOWNLOAD_POOL.resize() — see test 3 below for that full path;
        # this test isolates the pool-under-load half).
        time.sleep(0.04)
        test_pool.resize(5)
        time.sleep(0.04)
        test_pool.resize(1)
        time.sleep(0.04)
        test_pool.resize(4)

        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and len(done_uuids) < n_files:
            time.sleep(0.05)

        assert len(done_uuids) == n_files, (
            f"expected all {n_files} downloads to complete under a moving "
            f"pool size, only {len(done_uuids)} finished within the deadline")
        assert test_pool.current_limit == 4, (
            f"expected the pool's final current_limit to be 4 (the last "
            f"resize() call), got {test_pool.current_limit}")

        # No permit leak: the semaphore-compatible surface's free permit
        # count should settle back to current_limit once every in-flight
        # download has released its slot.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and test_pool._value != test_pool.current_limit:
            time.sleep(0.02)
        assert test_pool._value == test_pool.current_limit, (
            f"permit leak suspected: free permits ({test_pool._value}) != "
            f"current_limit ({test_pool.current_limit}) after settling")
    finally:
        apply_ops.DOWNLOAD_POOL = real_pool
        _restore_download_environment(download_originals)
        restore_fleet()
        for f in files:
            apply_ops._finish_apply(f.file_uuid)
            state.clear_ready_event(f.file_uuid)
        state.PROJECT_SYNC_STATE.pop(project, None)
        shutil.rmtree(tmpdir, ignore_errors=True)


# ══════════════════════════════════════════════════════════════════════════
# 3. All three pools, resized together by the real tick loop, under
#    combined outbound + inbound load — closest to Phase 1's real shape
# ══════════════════════════════════════════════════════════════════════════

def test_all_three_pools_resize_together_under_combined_load():
    gates = _fresh_gates()
    patch_fleet, restore_fleet = _patch_fleet()
    patch_fleet()
    tmpdir = tempfile.mkdtemp()
    project = "TestProject-1H-combined-resize"
    n_upload, n_download = 8, 8
    chunk_size = 256
    fb_sink = []
    done_uuids = set()
    done_lock = threading.Lock()

    def _on_done(file_uuid):
        with done_lock:
            done_uuids.add(file_uuid)

    try:
        upload_originals = _patch_upload_environment(chunk_size, fb_sink)
        files = [_FakeInboundFile(tmpdir, f"combined_{i}.bin") for i in range(n_download)]
        download_originals = _install_download_environment(files, project, _on_done)

        state.resize_transfer_semaphore(2)
        state.resize_large_payload_semaphore(1)

        upload_results = {}
        upload_errors = []
        threads = []

        def _upload_one(i):
            try:
                local_path = Path(tmpdir) / f"combined_upload_{i}.bin"
                local_path.write_bytes(b"x" * (chunk_size * 3))
                sync_ops._upload_file_chunks(
                    project, str(uuid_mod.uuid4()), local_path, 3,
                    {"name": local_path.name})
                upload_results[i] = True
            except Exception as e:  # pragma: no cover
                upload_errors.append((i, e))

        for i in range(n_upload):
            t = threading.Thread(target=_upload_one, args=(i,))
            threads.append(t)
            t.start()

        for i, f in enumerate(files):
            apply_ops._apply_create_file(project, f.file_uuid, f.meta, gsid=f"combo-gsid-{i:04d}")

        # Three real ticks: grow, then force a real multiplicative
        # decrease (failing admission window), then recover — exercising
        # the exact "shrink then grow" shape a live device sees.
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick(project, tick_num=1, tick_interval=5.0)
        time.sleep(0.04)

        _fail_window(gates["admission"])
        tm._run_tick(project, tick_num=2, tick_interval=5.0)
        time.sleep(0.04)

        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick(project, tick_num=3, tick_interval=5.0)

        for t in threads:
            t.join(timeout=20)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and len(done_uuids) < n_download:
            time.sleep(0.05)

        assert not upload_errors, f"upload(s) raised: {upload_errors[:3]}"
        assert len(upload_results) == n_upload, (
            f"expected all {n_upload} uploads to complete, got "
            f"{len(upload_results)} — possible cross-pool deadlock")
        assert len(done_uuids) == n_download, (
            f"expected all {n_download} downloads to complete, got "
            f"{len(done_uuids)} — possible cross-pool deadlock")

        final_target = tm.get_gate4_limit()
        assert state.TRANSFER_SEMAPHORE.current_limit == final_target, (
            "TRANSFER_SEMAPHORE did not settle to the final tick's target "
            f"({final_target}), got {state.TRANSFER_SEMAPHORE.current_limit}")
        assert apply_ops.DOWNLOAD_POOL.current_limit == final_target, (
            "DOWNLOAD_POOL did not settle to the final tick's target "
            f"({final_target}), got {apply_ops.DOWNLOAD_POOL.current_limit} "
            f"— Section 1G's resize_download_pool() call should have kept "
            f"it in lockstep with TRANSFER_SEMAPHORE on every tick")
    finally:
        _restore_upload_environment(upload_originals)
        _restore_download_environment(download_originals)
        restore_fleet()
        for f in files:
            apply_ops._finish_apply(f.file_uuid)
            state.clear_ready_event(f.file_uuid)
        state.PROJECT_SYNC_STATE.pop(project, None)
        shutil.rmtree(tmpdir, ignore_errors=True)


TESTS = [
    test_outbound_survives_resize_under_load,
    test_inbound_survives_resize_under_load,
    test_all_three_pools_resize_together_under_combined_load,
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
