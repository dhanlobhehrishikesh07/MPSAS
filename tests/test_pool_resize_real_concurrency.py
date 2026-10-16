"""
tests/test_pool_resize_real_concurrency.py
───────────────────────────────────────────
Stage 6, NEXT_STEPS task 5.  Plan: ACTIVE_DOCS/TIER_A_session_notes/
SESSION_2026-10-15_0719_STAGE6_T5.md (approved by owner).

Why this file exists
────────────────────
tests/test_phase1_resize_under_load.py resizes the real pools under real
transfers but only compares pool.current_limit with the tick's target; it
never counts how many tasks REALLY run at once.  That is how the shrink
defect (resize(smaller) under a backlog left every worker running) passed
every resize test.  This file counts real concurrency, with a counter that
the tasks keep themselves (it never reads the pool's own bookkeeping), on
the REAL shared pools, the REAL resize helpers, the REAL throttle tick and
the REAL upload/download code.  Only the Drive and Firebase network edges
are faked, exactly as in the rest of this test series.

Levels
──────
  L1  one test per real pool (TRANSFER_SEMAPHORE, LARGE_PAYLOAD_SEMAPHORE,
      SYNC_DISPATCH_POOL, DOWNLOAD_POOL, DOWNLOAD_CHUNK_POOL): a backlog of
      200 counted tasks, real resize helper shrinks 8 -> 2, real
      concurrency must be <= 2 after a 0.3 s grace window; then grow
      2 -> 6, real concurrency must reach 6 within 0.3 s.
      SHRINK assertions fail on the pre-task-4 pool code.  The GROW
      assertion cannot fail on the old code (growth always worked); it is
      a regression guard.
  L2  the real tick (throttle_monitor._run_tick) drives ALL FIVE pools at
      once from real Gate objects: a failing tick shrinks them, a clean
      tick grows them.  Each pool's real concurrency must stay within its
      own new limit, and the limit must really have dropped (so the test
      cannot pass by doing nothing).
  L3  real transfer code: sync_ops._upload_file_chunks (small files ->
      TRANSFER_SEMAPHORE, large files -> LARGE_PAYLOAD_SEMAPHORE) and
      apply_ops._apply_create_file (-> DOWNLOAD_POOL).  Concurrent chunk
      operations are counted at the faked Drive edge while a real failing
      tick shrinks the pools mid-flight; afterwards every file must still
      complete.
  L4  monitoring inside the tests: ASSERTED = the tasks' own counter;
      PRINTED on failure = queue/limit/worker counters of the pool.

Every test restores each real pool to its original size and the global
gate state (state.LOCAL_GATES, throttle_monitor's gate4 limit), and checks
it, so nothing leaks into other test files.

Standalone script, same convention as the other files in this series
(also collectable by pytest):
    python tests/test_pool_resize_real_concurrency.py
"""
import shutil
import sys
import tempfile
import threading
import time
import uuid as uuid_mod
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import Gate                                  # noqa: E402
from sync_engine import state, sync_ops, apply_ops                 # noqa: E402
import sync_engine.throttle_monitor as tm                          # noqa: E402
import sync_engine.fleet_client as fleet_client                    # noqa: E402

START = 8
SHRINK_TO = 2
GROW_TO = 6
N_TASKS = 200
TASK_SECONDS = 0.15
RESIZE_AFTER = 0.5
GRACE = 0.3
OBSERVE = 1.5
GROW_WITHIN = 0.3
SAMPLE_EVERY = 0.05


# ══════════════════════════════════════════════════════════════════════════
# Shared helpers
# ══════════════════════════════════════════════════════════════════════════

class _Meter:
    """Independent concurrency counter: the tasks (or the faked Drive
    edge) call enter()/exit() themselves."""

    def __init__(self):
        self.lock = threading.Lock()
        self.now = 0
        self.completed = 0
        self.starts = []          # (seconds since t0, concurrency after start)
        self.t0 = time.monotonic()

    def t(self):
        return time.monotonic() - self.t0

    def enter(self):
        with self.lock:
            self.now += 1
            self.starts.append((time.monotonic() - self.t0, self.now))

    def leave(self):
        with self.lock:
            self.now -= 1
            self.completed += 1

    def peak_between(self, t_from, t_to=None):
        with self.lock:
            vals = [(t, n) for (t, n) in self.starts
                    if t >= t_from and (t_to is None or t <= t_to)]
        if not vals:
            return None
        return max(vals, key=lambda x: x[1])[1], max(vals, key=lambda x: x[1])[0]

    def snapshot(self):
        with self.lock:
            return self.now, self.completed


def _wait_until(cond, timeout=5.0, step=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return True
        time.sleep(step)
    return cond()


def _settle(pool, n, timeout=8.0):
    """Wait until the pool's badge table is exactly 1..n (all surplus
    workers have left, all missing ones have started).  A pool without a
    badge table (the pre-task-4 implementation, used only to prove that
    the shrink checks fail on the old code) gets a fixed short wait."""
    if not hasattr(pool, "_badges"):
        time.sleep(0.5)
        return True
    want = set(range(1, n + 1))

    def ok():
        with pool._resize_lock:
            return set(pool._badges) == want
    return _wait_until(ok, timeout)


def _pool_report(pool):
    try:
        with pool._resize_lock:
            badges = sorted(pool._badges)
            pending = len(pool._tasks)
        return (f"limit={pool.current_limit} badges={badges} "
                f"running={pool.active_count} queued={pending}")
    except AttributeError:
        return f"limit={pool.current_limit} running={pool.active_count}"


def _real_pools():
    """(label, pool, real resize helper) for the five real pools."""
    return [
        ("TRANSFER_SEMAPHORE", state.TRANSFER_SEMAPHORE,
         state.resize_transfer_semaphore),
        ("LARGE_PAYLOAD_SEMAPHORE", state.LARGE_PAYLOAD_SEMAPHORE,
         state.resize_large_payload_semaphore),
        ("SYNC_DISPATCH_POOL", state.SYNC_DISPATCH_POOL,
         state.resize_sync_dispatch_pool),
        ("DOWNLOAD_POOL", apply_ops.DOWNLOAD_POOL,
         apply_ops.resize_download_pool),
        ("DOWNLOAD_CHUNK_POOL", apply_ops.DOWNLOAD_CHUNK_POOL,
         apply_ops.resize_download_chunk_pool),
    ]


def _fresh_gates():
    gates = {
        "admission": Gate("admission", floor=4.0, safety_ceiling=1000.0, window_size=8),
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
    return restore


class _GlobalState:
    """Saves and restores everything a real tick touches globally."""

    def __init__(self):
        self.pools = _real_pools()
        self.limits = {name: pool.current_limit for name, pool, _ in self.pools}
        self.gate4 = tm.get_gate4_limit()
        self.local_gates = dict(state.LOCAL_GATES)
        self.restore_fleet = None

    def begin(self):
        gates = _fresh_gates()
        self.restore_fleet = _patch_fleet()
        return gates

    def end(self):
        problems = []
        if self.restore_fleet:
            self.restore_fleet()
        for name, pool, helper in self.pools:
            helper(self.limits[name])
        for name, pool, _ in self.pools:
            if not _settle(pool, self.limits[name]):
                problems.append(f"{name} did not settle at {self.limits[name]}: "
                                f"{_pool_report(pool)}")
            elif pool.current_limit != self.limits[name]:
                problems.append(f"{name} limit {pool.current_limit} != "
                                f"original {self.limits[name]}")
        tm._set_gate4_limit(self.gate4)
        state.LOCAL_GATES.clear()
        state.LOCAL_GATES.update(self.local_gates)
        assert not problems, "pool restore check failed: " + "; ".join(problems)


def _drain(meters_and_stops, timeout=10.0):
    for stop in meters_and_stops:
        stop.set()


# ══════════════════════════════════════════════════════════════════════════
# L1 — one real pool, real resize helper, counted backlog
# ══════════════════════════════════════════════════════════════════════════

def _l1_case(label, pool, helper):
    original = pool.current_limit
    meter = _Meter()
    stop = threading.Event()
    samples = []

    def task():
        if stop.is_set():
            return
        meter.enter()
        try:
            time.sleep(TASK_SECONDS)
        finally:
            meter.leave()

    def sample():
        now, done = meter.snapshot()
        samples.append(f"t={meter.t():.2f} serving={now} done={done} "
                       f"{_pool_report(pool)}")

    try:
        helper(START)
        assert _settle(pool, START), f"{label}: could not seed {START} workers"
        meter.t0 = time.monotonic()
        for _ in range(N_TASKS):
            pool.submit(task)

        while meter.t() < RESIZE_AFTER:
            sample()
            time.sleep(SAMPLE_EVERY)
        t_resize = meter.t()
        helper(SHRINK_TO)
        while meter.t() < t_resize + GRACE + OBSERVE:
            sample()
            time.sleep(SAMPLE_EVERY)

        _, done = meter.snapshot()
        assert done < N_TASKS - 20, (
            f"{label}: test setup broken, backlog finished early ({done} done)")
        peak = meter.peak_between(t_resize + GRACE)
        assert peak is not None, f"{label}: no task started after the grace window"
        if peak[0] > SHRINK_TO:
            raise AssertionError(
                f"{label}: peak concurrency {peak[0]} after resize({SHRINK_TO}); "
                f"allowed {SHRINK_TO} (resize at t={t_resize:.2f}s, grace "
                f"{GRACE}s, peak seen at t={peak[1]:.2f}s; {_pool_report(pool)}). "
                f"Samples: " + "; ".join(samples))

        # GROW (regression guard: growth always worked)
        t_grow = meter.t()
        helper(GROW_TO)
        time.sleep(GROW_WITHIN + 0.1)
        gpeak = meter.peak_between(t_grow, t_grow + GROW_WITHIN)
        assert gpeak is not None and gpeak[0] >= GROW_TO, (
            f"{label}: after resize({GROW_TO}) real concurrency reached "
            f"{gpeak[0] if gpeak else 0} within {GROW_WITHIN}s; "
            f"{_pool_report(pool)}")
    finally:
        stop.set()
        _wait_until(lambda: meter.snapshot()[0] == 0, 10)
        time.sleep(0.2)
        helper(original)
        restored = _settle(pool, original)
        assert restored and pool.current_limit == original, (
            f"{label}: pool not restored to {original}: {_pool_report(pool)}")


def test_l1_transfer_semaphore_shrink_and_grow_real_concurrency():
    _l1_case("TRANSFER_SEMAPHORE", state.TRANSFER_SEMAPHORE,
             state.resize_transfer_semaphore)


def test_l1_large_payload_semaphore_shrink_and_grow_real_concurrency():
    _l1_case("LARGE_PAYLOAD_SEMAPHORE", state.LARGE_PAYLOAD_SEMAPHORE,
             state.resize_large_payload_semaphore)


def test_l1_sync_dispatch_pool_shrink_and_grow_real_concurrency():
    _l1_case("SYNC_DISPATCH_POOL", state.SYNC_DISPATCH_POOL,
             state.resize_sync_dispatch_pool)


def test_l1_download_pool_shrink_and_grow_real_concurrency():
    _l1_case("DOWNLOAD_POOL", apply_ops.DOWNLOAD_POOL,
             apply_ops.resize_download_pool)


def test_l1_download_chunk_pool_shrink_and_grow_real_concurrency():
    _l1_case("DOWNLOAD_CHUNK_POOL", apply_ops.DOWNLOAD_CHUNK_POOL,
             apply_ops.resize_download_chunk_pool)


# ══════════════════════════════════════════════════════════════════════════
# L2 — the real tick drives all five pools
# ══════════════════════════════════════════════════════════════════════════

def test_l2_real_tick_shrinks_and_regrows_all_five_pools_in_real_concurrency():
    g = _GlobalState()
    gates = g.begin()
    project = "TestProject-task5-realtick"
    pools = g.pools
    meters = {name: _Meter() for name, _, _ in pools}
    stop = threading.Event()
    tick_no = [0]

    def make_task(meter):
        def task():
            if stop.is_set():
                return
            meter.enter()
            try:
                time.sleep(TASK_SECONDS)
            finally:
                meter.leave()
        return task

    def tick(kind):
        tick_no[0] += 1
        for gate in gates.values():
            (_fail_window if kind == "fail" else _fill_clean_window)(gate)
        tm._run_tick(project, tick_num=tick_no[0], tick_interval=5.0)

    try:
        for name, pool, helper in pools:
            helper(START)
        for name, pool, _ in pools:
            assert _settle(pool, START), f"{name}: could not seed {START} workers"
        t0 = time.monotonic()
        for m in meters.values():
            m.t0 = t0
        for name, pool, _ in pools:
            task = make_task(meters[name])
            for _ in range(N_TASKS):
                pool.submit(task)
        time.sleep(RESIZE_AFTER)

        # ── shrink: real failing tick (retry up to 3 times so the test
        #    cannot pass vacuously on a tick that did not shrink)
        shrunk = False
        for _ in range(3):
            tick("fail")
            if all(pool.current_limit < START for _, pool, _ in pools):
                shrunk = True
                break
        t_tick = time.monotonic() - t0
        after = {name: pool.current_limit for name, pool, _ in pools}
        assert shrunk, ("real failing tick did not shrink every pool below "
                        f"{START}: {after}")
        time.sleep(GRACE + OBSERVE)

        for name, pool, _ in pools:
            _, done = meters[name].snapshot()
            assert done < N_TASKS - 20, f"{name}: setup broken, backlog finished early"
            peak = meters[name].peak_between(t_tick + GRACE)
            assert peak is not None, f"{name}: no task started after grace"
            assert peak[0] <= after[name], (
                f"{name}: peak concurrency {peak[0]} after the real tick shrank "
                f"it to {after[name]} (tick at t={t_tick:.2f}s, peak at "
                f"t={peak[1]:.2f}s; {_pool_report(pool)})")

        # ── grow: clean ticks until the gate-following pools rise
        follow = ["TRANSFER_SEMAPHORE", "SYNC_DISPATCH_POOL",
                  "DOWNLOAD_POOL", "DOWNLOAD_CHUNK_POOL"]
        grown = False
        for _ in range(8):
            before = {n: dict((nm, p) for nm, p, _ in pools)[n].current_limit
                      for n in follow}
            t_grow = time.monotonic() - t0
            tick("clean")
            now_l = {n: dict((nm, p) for nm, p, _ in pools)[n].current_limit
                     for n in follow}
            if all(now_l[n] > before[n] for n in follow):
                grown = True
                break
        assert grown, ("clean ticks never grew the gate-following pools: "
                       f"{now_l}")
        time.sleep(GROW_WITHIN + 0.1)
        for n in follow:
            pool = dict((nm, p) for nm, p, _ in pools)[n]
            want = pool.current_limit
            gpeak = meters[n].peak_between(t_grow, t_grow + GROW_WITHIN + 0.1)
            assert gpeak is not None and gpeak[0] >= want, (
                f"{n}: after the real grow tick real concurrency reached "
                f"{gpeak[0] if gpeak else 0}, wanted {want}; {_pool_report(pool)}")
    finally:
        stop.set()
        _wait_until(lambda: all(m.snapshot()[0] == 0 for m in meters.values()), 10)
        time.sleep(0.2)
        state.PROJECT_SYNC_STATE.pop(project, None)
        g.end()


# ══════════════════════════════════════════════════════════════════════════
# L3 — real transfer code, concurrency counted at the faked Drive edge
# ══════════════════════════════════════════════════════════════════════════

class _FakeFbRef:
    def __init__(self, sink):
        self._sink = sink

    def update(self, payload):
        self._sink.append(payload)


def _l3_upload_case(label, pool_name, chunks_per_file, n_files):
    g = _GlobalState()
    gates = g.begin()
    project = f"TestProject-task5-upload-{label}"
    meter = _Meter()
    delay = [0.1]
    chunk_size = 256
    tmpdir = tempfile.mkdtemp()
    fb_sink = []
    results, errors, threads = {}, [], []
    pools = {n: (p, h) for n, p, h in g.pools}
    pool, helper = pools[pool_name]
    originals = {
        "CHUNK_SIZE": sync_ops.CHUNK_SIZE,
        "get_drive_service": sync_ops.get_drive_service,
        "drive_upload_chunk": sync_ops.drive_upload_chunk,
        "_fb_ref": sync_ops._fb_ref,
        "get_local_inventory": sync_ops.get_local_inventory,
        "save_local_inventory": sync_ops.save_local_inventory,
    }

    def counted_upload_chunk(service, chunk_data, name):
        meter.enter()
        try:
            time.sleep(delay[0])
        finally:
            meter.leave()
        return f"gdrive-{name}"

    try:
        sync_ops.CHUNK_SIZE = chunk_size
        sync_ops.get_drive_service = lambda: "fake-drive-service"
        sync_ops.drive_upload_chunk = counted_upload_chunk
        sync_ops._fb_ref = lambda path: _FakeFbRef(fb_sink)
        sync_ops.get_local_inventory = lambda project: {}
        sync_ops.save_local_inventory = lambda project, inv: None

        helper(START)
        assert _settle(pool, START)

        def upload_one(i):
            try:
                p = Path(tmpdir) / f"u_{i}.bin"
                p.write_bytes(b"x" * (chunk_size * chunks_per_file))
                sync_ops._upload_file_chunks(
                    project, str(uuid_mod.uuid4()), p, chunks_per_file,
                    {"name": p.name})
                results[i] = True
            except Exception as e:  # pragma: no cover
                errors.append((i, repr(e)))

        meter.t0 = time.monotonic()
        for i in range(n_files):
            t = threading.Thread(target=upload_one, args=(i,))
            threads.append(t)
            t.start()
        time.sleep(0.4)

        shrunk = False
        for n in range(3):
            for gate in gates.values():
                _fail_window(gate)
            tm._run_tick(project, tick_num=n + 1, tick_interval=5.0)
            if pool.current_limit < START:
                shrunk = True
                break
        t_tick = meter.t()
        allowed = pool.current_limit
        assert shrunk, f"{label}: real failing tick left {pool_name} at {allowed}"
        time.sleep(GRACE + 1.0)

        total = n_files * chunks_per_file
        _, done = meter.snapshot()
        assert done < total - 10, f"{label}: setup broken, uploads finished early"
        peak = meter.peak_between(t_tick + GRACE)
        assert peak is not None, f"{label}: no chunk started after grace"
        if peak[0] > allowed:
            raise AssertionError(
                f"{label}: {peak[0]} chunk uploads ran at once after the real "
                f"tick shrank {pool_name} to {allowed} (tick at t={t_tick:.2f}s,"
                f" peak at t={peak[1]:.2f}s; {_pool_report(pool)})")

        delay[0] = 0.002          # let the rest finish quickly
        for t in threads:
            t.join(timeout=40)
        assert not errors, f"{label}: upload(s) raised: {errors[:3]}"
        assert len(results) == n_files and all(not t.is_alive() for t in threads), (
            f"{label}: only {len(results)}/{n_files} uploads completed")
    finally:
        delay[0] = 0.002
        for t in threads:
            t.join(timeout=40)
        for name, value in originals.items():
            setattr(sync_ops, name, value)
        state.PROJECT_SYNC_STATE.pop(project, None)
        shutil.rmtree(tmpdir, ignore_errors=True)
        g.end()


def test_l3_real_small_file_uploads_respect_a_real_tick_shrink_on_transfer_pool():
    # 3 chunks per file is below the huge-payload threshold (4.0): TRANSFER_SEMAPHORE
    _l3_upload_case("small", "TRANSFER_SEMAPHORE", chunks_per_file=3, n_files=80)


def test_l3_real_large_file_uploads_respect_a_real_tick_shrink_on_large_payload_pool():
    # 6 chunks per file is at/above the threshold: LARGE_PAYLOAD_SEMAPHORE
    _l3_upload_case("large", "LARGE_PAYLOAD_SEMAPHORE", chunks_per_file=6, n_files=40)


class _FakeInboundFile:
    def __init__(self, tmpdir, name):
        import hashlib
        self.file_uuid = str(uuid_mod.uuid4())
        self.content = f"contents-of-{name}".encode() * 8
        self.chunk_hash = hashlib.sha256(self.content).hexdigest()
        self.local_path = Path(tmpdir) / name
        self.gdrive_id = f"gdrive-{self.file_uuid}"
        self.meta = {"name": name, "size_bytes": len(self.content),
                     "parent_id": "root", "checksum": self.chunk_hash,
                     "total_chunks": 1}


def test_l3_real_downloads_respect_a_real_tick_shrink_on_download_pool():
    g = _GlobalState()
    gates = g.begin()
    project = "TestProject-task5-download"
    n_files = 120
    tmpdir = tempfile.mkdtemp()
    meter = _Meter()
    delay = [0.1]
    done_uuids = set()
    done_lock = threading.Lock()
    files = [_FakeInboundFile(tmpdir, f"d_{i}.bin") for i in range(n_files)]
    by_gdrive = {f.gdrive_id: f for f in files}
    by_uuid = {f.file_uuid: f for f in files}
    fake_inv = {"files": {}, "folders": {}}
    originals = {
        "_download_file_chunks": apply_ops._download_file_chunks,
        "get_drive_service": apply_ops.get_drive_service,
        "drive_download_chunk": apply_ops.drive_download_chunk,
        "get_local_inventory": apply_ops.get_local_inventory,
        "save_local_inventory": apply_ops.save_local_inventory,
        "_uuid_to_local_path_from_inv": apply_ops._uuid_to_local_path_from_inv,
        "mark_transfer_server_done": apply_ops.mark_transfer_server_done,
    }
    pool = apply_ops.DOWNLOAD_POOL
    helper = apply_ops.resize_download_pool

    real_download_file_chunks = apply_ops._download_file_chunks

    def counted_download_file(*args, **kwargs):
        # DOWNLOAD_POOL bounds how many of these run at once.  The chunk
        # network work inside is bounded by DOWNLOAD_CHUNK_POOL instead,
        # which hides a file-level overshoot at the Drive edge, so the
        # independent count is taken here, around the real function.
        meter.enter()
        try:
            return real_download_file_chunks(*args, **kwargs)
        finally:
            meter.leave()

    def counted_download_chunk(service, gdrive_id):
        time.sleep(delay[0])
        return by_gdrive[gdrive_id].content

    def mark_done(proj, file_uuid, server):
        with done_lock:
            done_uuids.add(file_uuid)

    try:
        apply_ops._download_file_chunks = counted_download_file
        apply_ops.get_drive_service = lambda: "fake-drive-service"
        apply_ops.drive_download_chunk = counted_download_chunk
        apply_ops.get_local_inventory = lambda proj: fake_inv
        apply_ops.save_local_inventory = lambda proj, inv: None
        apply_ops._uuid_to_local_path_from_inv = (
            lambda proj, uid, inv: by_uuid[uid].local_path)
        apply_ops.mark_transfer_server_done = mark_done
        state.PROJECT_SYNC_STATE[project] = {"transfer": {
            f.file_uuid: {"chunks": {"0": {"status": "READY",
                                           "gdrive_id": f.gdrive_id,
                                           "hash": f.chunk_hash}}}
            for f in files}}

        helper(START)
        assert _settle(pool, START)
        meter.t0 = time.monotonic()
        for i, f in enumerate(files):
            apply_ops._apply_create_file(project, f.file_uuid, f.meta,
                                         gsid=f"t5-gsid-{i:04d}")
        time.sleep(0.4)

        shrunk = False
        for n in range(3):
            for gate in gates.values():
                _fail_window(gate)
            tm._run_tick(project, tick_num=n + 1, tick_interval=5.0)
            if pool.current_limit < START:
                shrunk = True
                break
        t_tick = meter.t()
        allowed = pool.current_limit
        assert shrunk, f"download: real failing tick left DOWNLOAD_POOL at {allowed}"
        # Surplus file workers are each waiting on the shrunk chunk pool
        # (about 0.1 s per chunk, one lane), so they need up to
        # (START - allowed) * 0.1 s to finish their current file before
        # they may leave: the grace window is widened to cover that.
        dl_grace = GRACE + (START - allowed) * 0.1 + 0.2
        time.sleep(dl_grace + 1.0)

        _, done = meter.snapshot()
        assert done < n_files - 10, "download: setup broken, finished early"
        peak = meter.peak_between(t_tick + dl_grace)
        assert peak is not None, "download: no file download started after grace"
        if peak[0] > allowed:
            raise AssertionError(
                f"download: {peak[0]} file downloads ran at once after the real "
                f"tick shrank DOWNLOAD_POOL to {allowed} (tick at t={t_tick:.2f}s,"
                f" grace {dl_grace:.2f}s, peak at t={peak[1]:.2f}s; "
                f"{_pool_report(pool)})")

        delay[0] = 0.002
        assert _wait_until(lambda: len(done_uuids) == n_files, timeout=40), (
            f"download: only {len(done_uuids)}/{n_files} files completed")
    finally:
        delay[0] = 0.002
        _wait_until(lambda: len(done_uuids) == n_files, timeout=40)
        for name, value in originals.items():
            setattr(apply_ops, name, value)
        for f in files:
            apply_ops._finish_apply(f.file_uuid)
            state.clear_ready_event(f.file_uuid)
        state.PROJECT_SYNC_STATE.pop(project, None)
        shutil.rmtree(tmpdir, ignore_errors=True)
        g.end()


TESTS = [
    test_l1_transfer_semaphore_shrink_and_grow_real_concurrency,
    test_l1_large_payload_semaphore_shrink_and_grow_real_concurrency,
    test_l1_sync_dispatch_pool_shrink_and_grow_real_concurrency,
    test_l1_download_pool_shrink_and_grow_real_concurrency,
    test_l1_download_chunk_pool_shrink_and_grow_real_concurrency,
    test_l2_real_tick_shrinks_and_regrows_all_five_pools_in_real_concurrency,
    test_l3_real_small_file_uploads_respect_a_real_tick_shrink_on_transfer_pool,
    test_l3_real_large_file_uploads_respect_a_real_tick_shrink_on_large_payload_pool,
    test_l3_real_downloads_respect_a_real_tick_shrink_on_download_pool,
]


def main():
    failures = 0
    for t in TESTS:
        t_start = time.monotonic()
        try:
            t()
            print(f"PASS  {t.__name__}  ({time.monotonic() - t_start:.1f}s)")
        except AssertionError as e:
            failures += 1
            print(f"FAIL  {t.__name__}: {e}")
        except Exception as e:
            failures += 1
            print(f"ERROR {t.__name__}: {type(e).__name__}: {e}")
    print(f"\n{len(TESTS) - failures}/{len(TESTS)} passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
