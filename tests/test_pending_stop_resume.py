"""
tests/test_pending_stop_resume.py
─────────────────────────────────
Task 6B, end to end on the REAL code: five real pools, the real
sync_create_file / _upload_file_chunks / _apply_create_file /
_download_file_chunks, the real ServerThreadManager.stop() on the real core
facade, the real pending desk and the real resume. Only Google Drive and
Firebase are replaced by fakes at their edges (same approach as
tests/test_shutdown_real_transfers.py, whose environment is reused).

Proved: Stop in the middle of a transfer, "restart" (reopen, load the saved
list), and every unfinished file is finished exactly once with the right
bytes; files that did finish are never sent again; entries that are no longer
needed are dropped; entries that cannot be judged are kept.

Run with pytest, or one file on its own:  python tests/test_pending_stop_resume.py
"""
import json
import os
import sys
import threading
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, HERE)

import test_pool_resize_real_concurrency as H                                  # noqa: E402
from test_shutdown_real_transfers import _Env, _published, CHUNK               # noqa: E402
import core                                                                    # noqa: E402
import threads                                                                 # noqa: E402
from sync_engine import (state, sync_ops, apply_ops, lifecycle, pending,        # noqa: E402
                         pending_resume)


class _E2E(_Env):
    """_Env plus a persistent sender inventory, a pending-list path inside the
    temp folder, a registered peer device, and fakes for the few things the
    resume asks Firebase or the inventory."""

    def __enter__(self):
        super().__enter__()
        self.sender_inv = {"files": {}, "folders": {}}
        self.remote_inv = {"files": {}}
        self.remote_ok = True
        self.gsid_n = [0]
        self._set(sync_ops, get_local_inventory=lambda project: self.sender_inv)
        self._set(pending_resume,
                  find_uuid_by_name=self._find_uuid_by_name,
                  gate_before_dispatch=lambda p: None,
                  _fb_get=lambda path: self.remote_inv if self.remote_ok else None,
                  get_local_inventory=lambda proj: self.fake_inv,
                  _uuid_to_local_path_from_inv=lambda proj, u, inv: self._by_uuid[u].local_path,
                  _next_gsid=self._next_gsid)
        self._saved_registered = list(state.LIVE_STATE["registered"])
        state.LIVE_STATE["registered"] = ["other-device"]
        return self

    def _find_uuid_by_name(self, project, item_type, parent, name):
        for uid, m in self.sender_inv.get("files", {}).items():
            if m.get("name") == name and m.get("parent_id") == parent:
                return uid
        return None

    def _next_gsid(self, project):
        self.gsid_n[0] += 1
        return f"t6b-gsid-{1000 + self.gsid_n[0]:05d}"

    def __exit__(self, *exc):
        try:
            state.LIVE_STATE["registered"] = self._saved_registered
        finally:
            return super().__exit__(*exc)

    def real_stop(self, **kw):
        tm = threads.ServerThreadManager()
        tm._state = threads.RUNNING            # the real core facade does the rest
        return tm.stop(**kw)

    def restart_and_load(self):
        lifecycle.reopen_pools()
        pending.DESK.clear()                   # a new run starts with an empty desk
        return core.load_pending()


def _upload_files(env, n, chunks=3):
    paths = []
    for i in range(n):
        p = Path(env.tmp) / f"pu_{i}.bin"
        p.write_bytes(bytes([65 + i]) * (CHUNK * chunks))
        paths.append(p)
    return paths


def _start_upload(env, p):
    pk = str(p).lower()
    state._mark_sender_uploading(pk)           # what the watcher does first
    assert sync_ops.sync_create_file(env.project, p, "root", path_key=pk) != ""


def test_stop_mid_uploads_saves_the_unfinished_files_and_a_restart_sends_each_exactly_once():
    with _E2E("pu") as env:
        state.resize_sync_dispatch_pool(2)
        state.resize_transfer_semaphore(4)
        assert H._settle(state.SYNC_DISPATCH_POOL, 2) and H._settle(state.TRANSFER_SEMAPHORE, 4)
        env.up_delay[0] = 0.15
        paths = _upload_files(env, 6)
        for p in paths:
            _start_upload(env, p)
        assert H._wait_until(lambda: state.SYNC_DISPATCH_POOL.active_count == 2
                             and state.SYNC_DISPATCH_POOL.queued_count == 4, 5)
        assert pending.DESK.count() == 6

        rep = env.real_stop(drain_deadline_s=30, stall_guard_s=None)
        assert rep["drain"]["result"] == "clean"
        assert rep["pending"] == str(env.pend_path)
        assert _published(env.sink) == 2
        saved = json.loads(env.pend_path.read_text(encoding="utf-8"))["entries"]
        assert len(saved) == 4 and {e["kind"] for e in saved} == {"upload"}
        assert {e["reason"] for e in saved} == {"not_started"}
        done_names = {m["name"] for m in env.sender_inv["files"].values()}
        assert len(done_names) == 2
        assert {e["name"] for e in saved}.isdisjoint(done_names), "a finished file must not be in the list"
        assert {e["name"] for e in saved} | done_names == {p.name for p in paths}

        assert env.restart_and_load() == 4
        env.up_delay[0] = 0.01
        summary = pending_resume.resume_pending(wait_registered_s=1)
        assert summary["resubmitted"] == 4 and summary["failed"] == 0 and summary["deferred"] == 0
        assert state.SYNC_DISPATCH_POOL.wait_idle(30)
        assert _published(env.sink) == 6, "every file sent, none sent twice"
        names = [m["name"] for m in env.sender_inv["files"].values()]
        assert sorted(names) == sorted(p.name for p in paths) and len(set(names)) == 6
        assert H._wait_until(lambda: pending.DESK.count() == 0 and not env.pend_path.exists(), 5), \
            "all resumed: desk empty and the stale file deleted"


def test_hard_stage_mid_uploads_saves_interrupted_files_and_resume_completes_them():
    with _E2E("puh") as env:
        state.resize_sync_dispatch_pool(2)
        state.resize_transfer_semaphore(1)
        assert H._settle(state.SYNC_DISPATCH_POOL, 2) and H._settle(state.TRANSFER_SEMAPHORE, 1)
        env.up_delay[0] = 0.4
        paths = _upload_files(env, 2)
        for p in paths:
            _start_upload(env, p)
        assert H._wait_until(lambda: state.SYNC_DISPATCH_POOL.active_count == 2
                             and state.TRANSFER_SEMAPHORE.queued_count >= 3, 5)
        rep = env.real_stop(drain_deadline_s=0.5, stall_guard_s=None)
        assert rep["drain"]["result"] == "deadline" and "hard_stage" in rep
        assert _published(env.sink) == 0
        saved = json.loads(env.pend_path.read_text(encoding="utf-8"))["entries"]
        assert len(saved) == 2 and {e["reason"] for e in saved} == {"interrupted"}

        assert env.restart_and_load() == 2
        env.up_delay[0] = 0.01
        assert pending_resume.resume_pending(wait_registered_s=1)["resubmitted"] == 2
        assert state.SYNC_DISPATCH_POOL.wait_idle(30)
        assert _published(env.sink) == 2
        assert H._wait_until(lambda: pending.DESK.count() == 0 and not env.pend_path.exists(), 5)


def test_stop_mid_downloads_saves_the_unfinished_files_and_a_restart_fetches_each_exactly_once():
    with _E2E("pd") as env:
        apply_ops.resize_download_pool(2)
        apply_ops.resize_download_chunk_pool(1)
        assert H._settle(apply_ops.DOWNLOAD_POOL, 2) and H._settle(apply_ops.DOWNLOAD_CHUNK_POOL, 1)
        files = env.make_downloads(4)
        env.remote_inv = {"files": {f.file_uuid: f.meta for f in files}}
        env.dl_delay[0] = 0.5
        for i, f in enumerate(files):
            env.start_download(f, f"t6b-gsid-{i:04d}")
        assert H._wait_until(lambda: apply_ops.DOWNLOAD_POOL.active_count == 2
                             and apply_ops.DOWNLOAD_POOL.queued_count == 2, 5)
        assert pending.DESK.count() == 4

        rep = env.real_stop(drain_deadline_s=0.2, stall_guard_s=None)
        assert rep["drain"]["result"] == "deadline"
        finished = [f for f in files if f.local_path.exists()]
        unfinished = [f for f in files if not f.local_path.exists()]
        assert unfinished, "the test needs something left to resume"
        saved = json.loads(env.pend_path.read_text(encoding="utf-8"))["entries"]
        assert {e["file_uuid"] for e in saved} == {f.file_uuid for f in unfinished}, \
            "exactly the unfinished files are saved; a finished file is not"
        assert {e["reason"] for e in saved} <= {"not_started", "interrupted"}

        assert env.restart_and_load() == len(unfinished)
        env.dl_delay[0] = 0.01
        done_before = set(env.done_uuids)
        summary = pending_resume.resume_pending(wait_registered_s=1)
        assert summary["resubmitted"] == len(unfinished) and summary["failed"] == 0
        assert H._wait_until(lambda: all(f.local_path.exists() for f in files)
                             and apply_ops.DOWNLOAD_POOL.active_count == 0
                             and apply_ops.DOWNLOAD_POOL.queued_count == 0, 20)
        for f in files:
            assert f.local_path.read_bytes() == f.content, "matching bytes"
            assert not apply_ops._staging_path(f.local_path).exists()
        resumed_done = env.done_uuids - done_before
        assert resumed_done == {f.file_uuid for f in unfinished}, \
            "each unfinished file was finished exactly once; finished ones were not fetched again"
        assert H._wait_until(lambda: pending.DESK.count() == 0 and not env.pend_path.exists(), 5)


def test_resume_drops_entries_that_are_no_longer_needed_and_keeps_those_it_cannot_judge():
    with _E2E("pr") as env:
        files = env.make_downloads(4)
        gone, complete, unreachable, needed = files
        gone_up = Path(env.tmp) / "was_deleted.bin"                 # upload whose file is gone
        tracked_up = Path(env.tmp) / "already_up.bin"               # upload already in the inventory
        tracked_up.write_bytes(b"z" * 10)
        env.sender_inv["files"]["u-tracked"] = {"name": tracked_up.name, "parent_id": "root"}
        D = pending.DESK
        D.add(f"upload:{env.project}:k1", "upload", env.project, path=str(gone_up),
              parent_uuid="root", path_key="k1", name=gone_up.name)
        D.add(f"upload:{env.project}:k2", "upload", env.project, path=str(tracked_up),
              parent_uuid="root", path_key="k2", name=tracked_up.name)
        for f in files:
            D.add(f"download:{env.project}:{f.file_uuid}", "download", env.project,
                  file_uuid=f.file_uuid, gsid="g", name=f.local_path.name)
        complete.local_path.write_bytes(complete.content)            # already complete locally
        env.remote_inv = {"files": {f.file_uuid: f.meta for f in (complete, unreachable, needed)}}
        # `gone` is not in the remote inventory (deleted remotely)

        env.remote_ok = True
        env.dl_delay[0] = 0.01
        # make `unreachable` look unreachable by holding it in-flight (cannot be judged now)
        apply_ops._APPLYING_UUIDS.add(unreachable.file_uuid)
        try:
            summary = pending_resume.resume_pending(wait_registered_s=1)
        finally:
            apply_ops._APPLYING_UUIDS.discard(unreachable.file_uuid)
        assert summary == {"total": 6, "resubmitted": 1, "already_done": 4, "deferred": 1, "failed": 0}, summary
        assert H._wait_until(lambda: needed.local_path.exists()
                             and apply_ops.DOWNLOAD_POOL.active_count == 0, 15)
        assert needed.local_path.read_bytes() == needed.content
        left = {e["id"] for e in D.entries()}
        assert left == {f"download:{env.project}:{unreachable.file_uuid}"}, left


def test_resume_keeps_every_download_entry_when_firebase_cannot_be_reached():
    with _E2E("pf") as env:
        files = env.make_downloads(3)
        for f in files:
            pending.DESK.add(f"download:{env.project}:{f.file_uuid}", "download", env.project,
                             file_uuid=f.file_uuid, gsid="g", name=f.local_path.name)
        env.remote_ok = False
        summary = pending_resume.resume_pending(wait_registered_s=1)
        assert summary["deferred"] == 3 and summary["resubmitted"] == 0
        assert pending.DESK.count() == 3, "nothing may be lost just because the network is down"
        assert pending.DESK.save() == env.pend_path


def test_a_stop_during_the_resume_keeps_the_entries_that_were_not_reached():
    with _E2E("ps") as env:
        files = env.make_downloads(3)
        env.remote_inv = {"files": {f.file_uuid: f.meta for f in files}}
        for f in files:
            pending.DESK.add(f"download:{env.project}:{f.file_uuid}", "download", env.project,
                             file_uuid=f.file_uuid, gsid="g", name=f.local_path.name)
        stop = threading.Event()
        stop.set()                                            # the engine is stopping again
        summary = pending_resume.resume_pending(wait_registered_s=1, stop_event=stop)
        assert summary["deferred"] == 3 and summary["resubmitted"] == 0
        assert pending.DESK.save() == env.pend_path
        assert len(json.loads(env.pend_path.read_text())["entries"]) == 3


def test_a_refused_upload_while_stopping_is_saved_with_its_reason():
    with _E2E("prf") as env:
        paths = _upload_files(env, 1)
        lifecycle.close_top_level_pools()                      # the engine is stopping
        pk = str(paths[0]).lower()
        state._mark_sender_uploading(pk)
        assert sync_ops.sync_create_file(env.project, paths[0], "root", path_key=pk) == ""
        e = pending.DESK.get(f"upload:{env.project}:{pk}")
        assert e and e["reason"] == "refused_closing"
        assert not state._is_sender_uploading(pk), "the in-flight mark is released"
        assert pending.DESK.save() == env.pend_path


def test_a_normal_run_with_no_stop_leaves_nothing_on_the_desk_or_on_disk():
    with _E2E("pn") as env:
        state.resize_sync_dispatch_pool(2)
        assert H._settle(state.SYNC_DISPATCH_POOL, 2)
        for p in _upload_files(env, 5):
            _start_upload(env, p)
        assert state.SYNC_DISPATCH_POOL.wait_idle(30)
        assert _published(env.sink) == 5
        assert H._wait_until(lambda: pending.DESK.count() == 0, 5)
        assert not env.pend_path.exists(), "Level 0 never writes while files flow"


if __name__ == "__main__":
    sys.exit(__import__("pytest").main([__file__, "-q"]))
