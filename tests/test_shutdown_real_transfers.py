"""
tests/test_shutdown_real_transfers.py
─────────────────────────────────────
Task 6A, end to end on the REAL code: the five real pools, the real
_upload_file_chunks and the real _apply_create_file / _download_file_chunks,
with Google Drive and Firebase replaced by fakes at their edges (the same
approach as tests/test_pool_resize_real_concurrency.py, whose helpers are
reused here).

What is proved:
  * a drain lets running files finish and publish, returns the files that had
    not started, and those files can be sent again after a reopen;
  * the hard stage makes queued chunks fail fast, the waiting file tasks end,
    nothing half-finished is published, and a download keeps its staging file;
  * a file task removed from a queue releases its own guards, so the file can
    be fetched or sent again in the same process;
  * a submit to a closed pool is refused cleanly;
  * ServerThreadManager.stop() wired to the real core facade does all of it.

Run with pytest, or one file on its own:  python tests/test_shutdown_real_transfers.py
"""
import os
import shutil
import sys
import tempfile
import threading
import time
import uuid as uuid_mod
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, HERE)

import test_pool_resize_real_concurrency as H                       # noqa: E402
import threads                                                       # noqa: E402
from sync_engine import state, sync_ops, apply_ops, lifecycle, transfer_control, pending   # noqa: E402

CHUNK = 256


def _published(sink):
    return sum(1 for pl in sink
               if any(isinstance(v, dict) and v.get("status") == "UPLOAD_COMPLETE"
                      for v in pl.values()))


class _Env:
    """Real pools + fake Drive/Firebase for one test; restores everything."""

    def __init__(self, tag):
        self.tag = tag
        self.g = H._GlobalState()
        self.tmp = tempfile.mkdtemp()
        self.project = f"TestProject-task6A-{tag}"
        self.sink = []
        self.up_calls = []
        self.up_delay = [0.02]
        self.dl_delay = [0.02]
        self.done_uuids = set()
        self.done_lock = threading.Lock()
        self.files = []
        self.fake_inv = {"files": {}, "folders": {}}
        self._orig = {}

    def __enter__(self):
        self.g.begin()
        transfer_control.reset()
        # Task 6B: the pending desk is shared by the whole process and the real
        # stop saves it, so every test gets an empty desk and a list file inside
        # its own temp folder, never the project folder.
        self._pend_saved = pending.PENDING_PATH
        self.pend_path = Path(self.tmp) / "pending_work.json"
        pending.PENDING_PATH = self.pend_path
        pending.DESK.clear()
        self._set(sync_ops, CHUNK_SIZE=CHUNK,
                  get_drive_service=lambda: "fake-drive",
                  drive_upload_chunk=self._upload_chunk,
                  _fb_ref=lambda path: H._FakeFbRef(self.sink),
                  get_local_inventory=lambda project: {},
                  save_local_inventory=lambda project, inv: None)
        self._set(apply_ops,
                  get_drive_service=lambda: "fake-drive",
                  drive_download_chunk=self._download_chunk,
                  get_local_inventory=lambda proj: self.fake_inv,
                  save_local_inventory=lambda proj, inv: None,
                  _uuid_to_local_path_from_inv=lambda proj, uid, inv: self._by_uuid[uid].local_path,
                  mark_transfer_server_done=self._mark_done)
        self._by_uuid = {}
        return self

    def _set(self, mod, **kw):
        for k, v in kw.items():
            self._orig.setdefault((mod, k), getattr(mod, k))   # first original wins if patched twice
            setattr(mod, k, v)

    def _upload_chunk(self, service, chunk_data, name):
        self.up_calls.append(name)
        time.sleep(self.up_delay[0])
        return f"gdrive-{name}"

    def _download_chunk(self, service, gdrive_id):
        time.sleep(self.dl_delay[0])
        return self._by_gdrive[gdrive_id].content

    def _mark_done(self, proj, file_uuid, server):
        with self.done_lock:
            self.done_uuids.add(file_uuid)

    # uploads -----------------------------------------------------------
    def make_upload(self, i, chunks):
        p = Path(self.tmp) / f"u_{self.tag}_{i}.bin"
        p.write_bytes(b"x" * (CHUNK * chunks))
        return (self.project, str(uuid_mod.uuid4()), p, chunks, {"name": p.name})

    # downloads ---------------------------------------------------------
    def make_downloads(self, n):
        self.files = [H._FakeInboundFile(self.tmp, f"d_{self.tag}_{i}.bin") for i in range(n)]
        self._by_gdrive = {f.gdrive_id: f for f in self.files}
        self._by_uuid = {f.file_uuid: f for f in self.files}
        state.PROJECT_SYNC_STATE[self.project] = {"transfer": {
            f.file_uuid: {"chunks": {"0": {"status": "READY", "gdrive_id": f.gdrive_id,
                                           "hash": f.chunk_hash}}}
            for f in self.files}}
        return self.files

    def start_download(self, f, gsid):
        apply_ops._apply_create_file(self.project, f.file_uuid, f.meta, gsid=gsid)

    def __exit__(self, *exc):
        try:
            self.up_delay[0] = self.dl_delay[0] = 0.002
            lifecycle.reopen_pools()
            H._wait_until(lambda: state.SYNC_DISPATCH_POOL.active_count == 0
                          and apply_ops.DOWNLOAD_POOL.active_count == 0, 30)
            for (mod, k), v in self._orig.items():
                setattr(mod, k, v)
            for f in self.files:
                apply_ops._finish_apply(f.file_uuid)
                state.clear_ready_event(f.file_uuid)
            state.PROJECT_SYNC_STATE.pop(self.project, None)
            shutil.rmtree(self.tmp, ignore_errors=True)
        finally:
            pending.DESK.clear()
            pending.PENDING_PATH = self._pend_saved
            transfer_control.reset()
            self.g.end()
        return False


def _submit_upload(env, task):
    assert state.SYNC_DISPATCH_POOL.submit(sync_ops._upload_file_chunks, *task) is True


def test_drain_lets_running_uploads_publish_returns_queued_files_and_they_can_resume():
    with _Env("drain") as env:
        state.resize_sync_dispatch_pool(2)
        state.resize_transfer_semaphore(4)
        assert H._settle(state.SYNC_DISPATCH_POOL, 2) and H._settle(state.TRANSFER_SEMAPHORE, 4)
        env.up_delay[0] = 0.15
        tasks = [env.make_upload(i, 4) for i in range(6)]
        for t in tasks:
            _submit_upload(env, t)
        assert H._wait_until(lambda: state.SYNC_DISPATCH_POOL.active_count == 2
                             and state.SYNC_DISPATCH_POOL.queued_count == 4, 5)

        dropped = lifecycle.close_top_level_pools()
        assert sum(len(v) for v in dropped.values()) == 4, "the 4 files that had not started"
        assert state.TRANSFER_SEMAPHORE.closed is False, "chunk pools stay open for running files"
        rep = lifecycle.drain_top_level(deadline_s=30, stall_guard_s=None)
        assert rep["result"] == "clean"
        assert _published(env.sink) == 2, "the two running files must have been published"

        lifecycle.close_all_pools(grace_s=1.0)
        assert state.SYNC_DISPATCH_POOL.worker_count == 0
        lifecycle.reopen_pools()
        env.up_delay[0] = 0.01
        for fn, args, kwargs in [t for v in dropped.values() for t in v]:
            assert state.SYNC_DISPATCH_POOL.submit(fn, *args, **kwargs) is True
        assert state.SYNC_DISPATCH_POOL.wait_idle(30)
        assert _published(env.sink) == 6, "after the reopen every file is sent exactly once"


def test_hard_stage_on_uploads_fails_queued_chunks_fast_and_publishes_nothing_half_done():
    with _Env("hardup") as env:
        state.resize_sync_dispatch_pool(2)
        state.resize_transfer_semaphore(1)
        assert H._settle(state.SYNC_DISPATCH_POOL, 2) and H._settle(state.TRANSFER_SEMAPHORE, 1)
        env.up_delay[0] = 0.4
        for i in range(2):
            _submit_upload(env, env.make_upload(i, 3))     # 3 chunks = small-file pool (6+ is large)
        assert H._wait_until(lambda: state.SYNC_DISPATCH_POOL.active_count == 2
                             and state.TRANSFER_SEMAPHORE.queued_count >= 4, 5)
        lifecycle.close_top_level_pools()
        rep = lifecycle.drain_top_level(deadline_s=0.5, stall_guard_s=None)
        assert rep["result"] == "deadline"
        calls_at_abort = len(env.up_calls)
        t0 = time.monotonic()
        hs = lifecycle.hard_stage(grace_s=5)
        took = time.monotonic() - t0
        assert hs["stragglers"] == {}, hs
        assert took < 1.6, f"hard stage took {took:.2f}s; only one in-flight chunk may finish"
        assert len(env.up_calls) - calls_at_abort <= 1, "no new Drive call may start after the abort"
        assert _published(env.sink) == 0, "a half-uploaded file must never be published"
        assert state.SYNC_DISPATCH_POOL.active_count == 0

        lifecycle.close_all_pools(grace_s=1.0)
        lifecycle.reopen_pools()
        env.up_delay[0] = 0.01
        _submit_upload(env, env.make_upload(9, 3))
        assert state.SYNC_DISPATCH_POOL.wait_idle(20)
        assert _published(env.sink) == 1, "uploads work again after the reopen"


def test_hard_stage_on_downloads_keeps_staging_releases_guards_and_resume_completes():
    with _Env("harddl") as env:
        apply_ops.resize_download_pool(2)
        apply_ops.resize_download_chunk_pool(1)
        assert H._settle(apply_ops.DOWNLOAD_POOL, 2) and H._settle(apply_ops.DOWNLOAD_CHUNK_POOL, 1)
        files = env.make_downloads(4)
        env.dl_delay[0] = 0.5
        for i, f in enumerate(files):
            env.start_download(f, f"t6-gsid-{i:04d}")
        assert H._wait_until(lambda: apply_ops.DOWNLOAD_POOL.active_count == 2
                             and apply_ops.DOWNLOAD_POOL.queued_count == 2, 5)

        dropped = lifecycle.close_top_level_pools()
        n_dropped = sum(len(v) for v in dropped.values())
        assert n_dropped == 2
        queued_files = [files[2], files[3]]
        for f in queued_files:
            assert f.file_uuid not in apply_ops._APPLYING_UUIDS, "dropped file must release its guard"

        assert lifecycle.drain_top_level(deadline_s=0.2, stall_guard_s=None)["result"] == "deadline"
        hs = lifecycle.hard_stage(grace_s=5)
        assert hs["stragglers"] == {}, hs

        interrupted = []
        for f in files[:2]:
            staging = apply_ops._staging_path(f.local_path)
            if f.local_path.exists():
                assert f.local_path.read_bytes() == f.content, "a finished file must be exact"
                assert not staging.exists()
            else:
                interrupted.append(f)
                assert staging.exists(), "an interrupted download keeps its staging file"
                assert f.file_uuid not in apply_ops._APPLYING_UUIDS
                assert f.file_uuid not in env.done_uuids
        assert interrupted, "the chunk queued behind the single lane must have been interrupted"

        lifecycle.close_all_pools(grace_s=1.0)
        lifecycle.reopen_pools()
        env.dl_delay[0] = 0.01
        for i, f in enumerate(files):
            if not f.local_path.exists():
                env.start_download(f, f"t6-gsid-{i + 100:04d}")
        assert H._wait_until(lambda: len(env.done_uuids) >= 3 and apply_ops.DOWNLOAD_POOL.active_count == 0
                             and apply_ops.DOWNLOAD_POOL.queued_count == 0, 20)
        assert H._wait_until(lambda: all(f.local_path.exists() for f in files), 10)
        for f in files:
            assert f.local_path.read_bytes() == f.content
            assert not apply_ops._staging_path(f.local_path).exists()


def test_queued_upload_released_by_the_stop_can_be_marked_again():
    with _Env("release") as env:
        marks = []
        env._set(sync_ops, _unmark_sender_uploading=lambda k: marks.append(k))
        state.resize_sync_dispatch_pool(1)
        assert H._settle(state.SYNC_DISPATCH_POOL, 1)
        env.up_delay[0] = 0.3
        t1, t2 = env.make_upload(0, 3), env.make_upload(1, 3)
        state.SYNC_DISPATCH_POOL.submit(sync_ops._upload_file_chunks, *t1, "key-running")
        assert H._wait_until(lambda: state.SYNC_DISPATCH_POOL.active_count == 1, 5)
        state.SYNC_DISPATCH_POOL.submit(sync_ops._upload_file_chunks, *t2, "key-queued")
        assert state.SYNC_DISPATCH_POOL.queued_count == 1
        lifecycle.close_top_level_pools()
        assert "key-queued" in marks, "the queued upload's in-flight mark must be released"
        assert "key-running" not in marks
        lifecycle.drain_top_level(deadline_s=30, stall_guard_s=None)
        assert "key-running" in marks, "the running one releases it itself, when it ends"


def test_submit_to_closed_pools_is_refused_cleanly():
    with _Env("refuse") as env:
        marks = []
        env._set(sync_ops, _unmark_sender_uploading=lambda k: marks.append(k))
        p = Path(env.tmp) / "new_file.bin"
        p.write_bytes(b"y" * 600)
        saved_registered = dict(state.LIVE_STATE.get("registered", {}))
        state.LIVE_STATE["registered"] = {"other-device": {}}
        try:
            lifecycle.close_top_level_pools()
            assert sync_ops.sync_create_file(env.project, p, "root", "key-new") == ""
            assert marks == ["key-new"], "the in-flight mark must be released on a refused upload"
            assert _published(env.sink) == 0

            f = env.make_downloads(1)[0]
            env.start_download(f, "t6-gsid-refused")
            assert f.file_uuid not in apply_ops._APPLYING_UUIDS, "refused download must release its guard"
            assert not f.local_path.exists()
            assert env.done_uuids == set()
        finally:
            state.LIVE_STATE["registered"] = saved_registered


def test_thread_manager_stop_on_the_real_core_drains_real_transfers():
    with _Env("tm") as env:
        state.resize_sync_dispatch_pool(2)
        state.resize_transfer_semaphore(4)
        assert H._settle(state.SYNC_DISPATCH_POOL, 2) and H._settle(state.TRANSFER_SEMAPHORE, 4)
        env.up_delay[0] = 0.1
        for i in range(5):
            _submit_upload(env, env.make_upload(i, 3))
        assert H._wait_until(lambda: state.SYNC_DISPATCH_POOL.active_count == 2, 5)

        tm = threads.ServerThreadManager()
        tm._state = threads.RUNNING                  # engine "running": stop() on the real core
        rep = tm.stop(drain_deadline_s=30, stall_guard_s=None)
        assert tm.state == threads.STOPPED
        assert rep["drain"]["result"] == "clean"
        assert rep["not_started"].get("SYNC_DISPATCH_POOL") == 3
        assert _published(env.sink) == 2
        assert all(p.closed for p in (state.SYNC_DISPATCH_POOL, apply_ops.DOWNLOAD_POOL,
                                       state.TRANSFER_SEMAPHORE, state.LARGE_PAYLOAD_SEMAPHORE,
                                       apply_ops.DOWNLOAD_CHUNK_POOL))
        assert state.SYNC_DISPATCH_POOL.worker_count == 0
        lifecycle.reopen_pools()
        assert not state.SYNC_DISPATCH_POOL.closed and H._wait_until(
            lambda: state.SYNC_DISPATCH_POOL.worker_count >= 1, 5)


if __name__ == "__main__":
    sys.exit(__import__("pytest").main([__file__, "-q"]))
