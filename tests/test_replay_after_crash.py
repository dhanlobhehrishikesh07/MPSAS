"""
tests/test_replay_after_crash.py
────────────────────────────────
Task 6C, item 4: what journal replay does after a crash, on the REAL replay
and apply code (five real pools, real _apply_create_file and download path,
Drive and Firebase faked at their edges).

Background (from the code, proved below): the per-file "already applied"
record (state._journal_last_applied) lives in RAM only, so a new process
starts with it empty; and replay_journal() never re-applies this device's OWN
journal entries (it only advances the checkpoint). Hence:

  * own entries do not rebuild the local inventory  -> why the catch-up scan
    needs recovery mode (tests/test_catch_up.py);
  * a CREATE entry for a file that is already complete locally is not skipped
    after a crash, so the file is downloaded AGAIN in full and swapped in
    atomically. That wastes bandwidth. It can never create a second copy of
    the file, which is what these tests pin down. The wasted download is the
    KNOWN issue recorded as NEXT_STEPS row 23 (persist the record or add a
    checksum short-circuit); test_known_waste_is_a_full_redownload documents
    today's behavior so that fixing it has to update one visible test.

Run with pytest, or one file on its own:  python tests/test_replay_after_crash.py
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, HERE)

import test_pool_resize_real_concurrency as H                  # noqa: E402
from test_shutdown_real_transfers import _Env                   # noqa: E402
from sync_engine import state, apply_ops, replay                # noqa: E402


class _Replay(_Env):
    def __enter__(self):
        super().__enter__()
        apply_ops.resize_download_pool(2)
        apply_ops.resize_download_chunk_pool(2)
        assert H._settle(apply_ops.DOWNLOAD_POOL, 2) and H._settle(apply_ops.DOWNLOAD_CHUNK_POOL, 2)
        self.dl_calls = []
        orig = self._download_chunk

        def counting(service, gdrive_id):
            self.dl_calls.append(gdrive_id)
            return orig(service, gdrive_id)
        self._set(apply_ops, drive_download_chunk=counting)
        return self

    def complete_local_file(self):
        f = self.make_downloads(1)[0]
        f.local_path.write_bytes(f.content)
        self.fake_inv["files"][f.file_uuid] = dict(f.meta)
        return f

    def forget_applied_record(self, f):
        """What a new process starts with: an empty per-file applied record."""
        with state._journal_last_applied_lock:
            state._journal_last_applied.pop(f.file_uuid, None)

    def entry(self, f, origin="other-device"):
        return {"action": "CREATE", "uuid": f.file_uuid, "origin": origin, "gsid": "g-0001",
                "meta": f.meta}


def _files_in(dirpath):
    return sorted(p.name for p in dirpath.iterdir())


def test_replaying_a_create_for_an_already_complete_file_never_makes_a_second_copy():
    with _Replay("dup") as env:
        f = env.complete_local_file()
        env.forget_applied_record(f)
        replay._apply_journal_entry(env.project, "g-0001", env.entry(f))
        assert H._wait_until(lambda: f.file_uuid in env.done_uuids
                             and apply_ops.DOWNLOAD_POOL.active_count == 0, 15)
        assert f.local_path.read_bytes() == f.content, "the file is intact"
        assert _files_in(f.local_path.parent) == [f.local_path.name], \
            "one file only: no staging leftover, no renamed copy"
        same_name = [u for u, m in env.fake_inv["files"].items() if m["name"] == f.meta["name"]]
        assert same_name == [f.file_uuid], "the inventory still has exactly one record for it"
        assert env.done_uuids == {f.file_uuid}


def test_known_waste_is_a_full_redownload():
    """Documents TODAY's behavior (NEXT_STEPS row 23): the record is empty after
    a restart, so the complete file is fetched again. When row 23 is fixed this
    test must change to expect zero downloads."""
    with _Replay("waste") as env:
        f = env.complete_local_file()
        env.forget_applied_record(f)
        replay._apply_journal_entry(env.project, "g-0001", env.entry(f))
        assert H._wait_until(lambda: f.file_uuid in env.done_uuids, 15)
        assert len(env.dl_calls) == f.meta["total_chunks"], "every chunk was downloaded again"


def test_within_one_run_the_per_file_record_skips_the_same_entry():
    with _Replay("gate") as env:
        f = env.complete_local_file()
        state.set_last_applied_gsid(f.file_uuid, "g-0001")      # what a live run has recorded
        try:
            replay._apply_journal_entry(env.project, "g-0001", env.entry(f))
            assert apply_ops.DOWNLOAD_POOL.wait_idle(5)
            assert env.dl_calls == [] and env.done_uuids == set(), "a live run does not re-download"
        finally:
            env.forget_applied_record(f)


def test_replay_never_re_applies_this_devices_own_entries_it_only_advances_the_checkpoint():
    with _Replay("own") as env:
        f = env.make_downloads(1)[0]                  # a file THIS device uploaded before the crash
        journal = {"g-0001": {"action": "CREATE", "uuid": f.file_uuid, "origin": "me",
                              "meta": f.meta, "gsid": "g-0001"}}
        checkpoints = []
        env._set(replay, _fb_get=lambda path: journal, get_device_name=lambda: "me",
                 get_checkpoint=lambda p: "", set_checkpoint=lambda p, g: checkpoints.append(g))
        env.forget_applied_record(f)
        replay.replay_journal(env.project)
        assert checkpoints == ["g-0001"], "the checkpoint moves on"
        assert env.fake_inv["files"] == {}, "the local inventory is NOT rebuilt from our own entries"
        assert env.dl_calls == []
        assert state.get_last_applied_gsid(f.file_uuid) == "g-0001", "only the in-RAM record is warmed"
        env.forget_applied_record(f)


def test_replaying_a_foreign_entry_for_a_missing_file_downloads_it_once():
    with _Replay("miss") as env:
        f = env.make_downloads(1)[0]
        env.forget_applied_record(f)
        replay._apply_journal_entry(env.project, "g-0001", env.entry(f))
        assert H._wait_until(lambda: f.local_path.exists() and f.file_uuid in env.done_uuids, 15)
        assert f.local_path.read_bytes() == f.content and len(env.dl_calls) == f.meta["total_chunks"]


if __name__ == "__main__":
    sys.exit(__import__("pytest").main([__file__, "-q"]))
