"""
tests/test_catch_up.py
──────────────────────
Task 6C: sync_engine.catch_up.run_catch_up on the REAL watcher handler
(_ProjectWatcher._trigger_sync), the REAL local inventory, the REAL
sync_create_file / sync_create_folder / _upload_file_chunks and the five real
pools. Only Google Drive and Firebase are faked at their edges, and every
SERVER_DIR is redirected into a temp folder so nothing is written into the
project. (Environment reused from tests/test_shutdown_real_transfers.py.)

Run with pytest, or one file on its own:  python tests/test_catch_up.py
"""
import os
import sys
import threading
import time
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, HERE)

import test_pool_resize_real_concurrency as H                              # noqa: E402
from test_shutdown_real_transfers import _Env, _published, CHUNK           # noqa: E402
from sync_engine import (state, sync_ops, lifecycle, inventory, catch_up,    # noqa: E402
                         watcher)
from sync_engine.config import STAGING_FILE_SUFFIX                         # noqa: E402

LONG_AGO = 0.0                       # a "since" that makes every file newer
FUTURE = lambda: time.time() + 3600  # noqa: E731  a "since" that makes every file older


class _Scan(_Env):
    """_Env + the real inventory under a temp SERVER_DIR + a registered peer."""

    def __enter__(self):
        super().__enter__()
        self.server_dir = Path(self.tmp) / "Server"
        self.proj_dir = self.server_dir / self.project
        self.proj_dir.mkdir(parents=True)
        for name, mod in list(sys.modules.items()):
            if name.startswith("sync_engine") and getattr(mod, "SERVER_DIR", None) is not None:
                self._set(mod, SERVER_DIR=self.server_dir)
        self._set(sync_ops, get_local_inventory=inventory.get_local_inventory,
                  save_local_inventory=inventory.save_local_inventory)
        self._set(watcher, gate_before_dispatch=lambda p: None)
        self.remote_inv = {"files": {}, "folders": {}}      # None = Firebase unreachable
        self._set(catch_up, _fb_get=lambda path: self.remote_inv)
        self._saved_registered = list(state.LIVE_STATE["registered"])
        state.LIVE_STATE["registered"] = ["other-device"]
        state.resize_sync_dispatch_pool(3)
        state.resize_transfer_semaphore(4)
        assert H._settle(state.SYNC_DISPATCH_POOL, 3) and H._settle(state.TRANSFER_SEMAPHORE, 4)
        return self

    def __exit__(self, *exc):
        try:
            state.LIVE_STATE["registered"] = self._saved_registered
            try:
                inventory.flush_inventory_now(self.project)
            except Exception:
                pass
            for d in (inventory._inventory_ram, inventory._inventory_dirty):
                d.pop(self.project, None)
            inventory._name_index.pop(self.project, None)
        finally:
            return super().__exit__(*exc)

    def mk(self, rel, nchunks=2, fill=65):
        p = self.proj_dir / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(bytes([fill]) * (CHUNK * nchunks))
        return p

    def scan(self, since=LONG_AGO, mode="since_last_run", recovery=False, stop=None):
        return catch_up.run_catch_up(self.project, stop or threading.Event(), since=since,
                                     mode=mode, recovery=recovery)

    def settle(self):
        assert state.SYNC_DISPATCH_POOL.wait_idle(30)

    def names(self, kind="files"):
        return sorted(m["name"] for m in inventory.get_local_inventory(self.project)[kind].values())


def test_files_created_while_off_are_sent_once_and_a_second_scan_sends_nothing():
    with _Scan("a") as env:
        env.mk("a.bin")
        env.mk("sub/b.bin")
        env.mk("sub/deep/c.bin")
        r1 = env.scan()
        env.settle()
        assert r1["complete"] and r1["dispatched"] == 3 and r1["errors"] == 0, r1
        assert _published(env.sink) == 3
        assert env.names() == ["a.bin", "b.bin", "c.bin"]
        assert env.names("folders") == ["deep", "sub"], "the folders were published too"
        inv = inventory.get_local_inventory(env.project)
        fid = {m["name"]: u for u, m in inv["folders"].items()}
        files = {m["name"]: m for m in inv["files"].values()}
        assert files["a.bin"]["parent_id"] == "root"
        assert files["b.bin"]["parent_id"] == fid["sub"]
        assert files["c.bin"]["parent_id"] == fid["deep"]
        assert inv["folders"][fid["deep"]]["parent_id"] == fid["sub"]

        r2 = env.scan()                                   # "clean stop then start": nothing extra
        env.settle()
        assert r2["dispatched"] == 0 and r2["tracked"] == 3 and r2["folders_dispatched"] == 0
        assert _published(env.sink) == 3


def test_a_new_file_in_an_old_untracked_folder_gets_its_folder_published_first():
    with _Scan("anc") as env:
        env.mk("old/new.bin")
        r = env.scan()
        env.settle()
        assert r["dispatched"] == 1
        inv = inventory.get_local_inventory(env.project)
        fid = next(u for u, m in inv["folders"].items() if m["name"] == "old")
        assert next(iter(inv["files"].values()))["parent_id"] == fid
        assert any(any(isinstance(v, dict) and v.get("action") == "CREATE_FOLDER" for v in pl.values())
                   for pl in env.sink), "the folder reached Firebase, not only the local inventory"


def test_an_old_untracked_grandparent_folder_is_published_before_its_new_descendants():
    """A directory's timestamp changes when something is added to it, so only
    a folder TWO levels above a new file can still look old. It must still be
    published first, or the new file would point at a folder that exists only
    in the local inventory."""
    with _Scan("gp") as env:
        env._set(catch_up, SLACK_S=0.0)       # the real tolerance is 2 s; this test needs a 0.4 s gap
        (env.proj_dir / "old" / "mid").mkdir(parents=True)      # pre-existing, untracked
        time.sleep(0.4)
        since = time.time()
        time.sleep(0.1)
        env.mk("old/mid/new.bin")                                # newer than `since`; `old` is not
        r = env.scan(since=since)
        env.settle()
        assert r["dispatched"] == 1 and r["errors"] == 0, r
        assert env.names("folders") == ["mid", "old"], "both ancestors are tracked"
        published_folders = [v["name"] for pl in env.sink for v in pl.values()
                             if isinstance(v, dict) and v.get("action") == "CREATE_FOLDER"
                             for v in [v["meta"]]]
        assert sorted(published_folders) == ["mid", "old"], \
            "both reached Firebase, not only the local inventory"
        inv = inventory.get_local_inventory(env.project)
        fid = {m["name"]: u for u, m in inv["folders"].items()}
        assert inv["folders"][fid["mid"]]["parent_id"] == fid["old"]
        assert next(iter(inv["files"].values()))["parent_id"] == fid["mid"]


def test_an_empty_new_folder_is_published_and_an_empty_old_one_is_not():
    with _Scan("emp") as env:
        (env.proj_dir / "empty_dir").mkdir()
        r = env.scan()
        assert r["folders_dispatched"] == 1 and env.names("folders") == ["empty_dir"]
        r2 = env.scan(since=FUTURE())
        assert r2["folders_dispatched"] == 0


def test_older_files_are_left_alone_unless_the_mode_is_all():
    with _Scan("old") as env:
        env.mk("pre1.bin")
        env.mk("pre2.bin")
        r = env.scan(since=FUTURE())
        env.settle()
        assert r["older_skipped"] == 2 and r["dispatched"] == 0 and _published(env.sink) == 0
        r = env.scan(since=FUTURE(), mode="all")
        env.settle()
        assert r["dispatched"] == 2 and _published(env.sink) == 2


def test_first_run_without_a_reference_scans_no_files_and_off_scans_nothing():
    with _Scan("ref") as env:
        env.mk("x.bin")
        r = env.scan(since=None, mode="since_last_run")
        assert r["complete"] and r["examined"] == 0 and r["dispatched"] == 0
        r = env.scan(since=LONG_AGO, mode="off")
        assert r["complete"] and r["examined"] == 0 and r["dispatched"] == 0
        env.settle()
        assert _published(env.sink) == 0
        r = env.scan(since=None, mode="all")
        env.settle()
        assert r["dispatched"] == 1 and _published(env.sink) == 1, "'all' needs no reference"


def test_hidden_staging_quarantine_and_receiver_files_are_never_sent():
    with _Scan("hid") as env:
        env.mk("ok.bin")
        env.mk("half.bin" + STAGING_FILE_SUFFIX)
        env.mk(".inventory_cache.json")
        env.mk("x.checkpoint")
        env.mk(".mpsas_quarantine/bad.bin")
        busy = env.mk("being_written.bin")
        state._mark_receiver_path(busy)             # a download is writing it right now
        try:
            r = env.scan()
            env.settle()
        finally:
            state._unmark_receiver_path(busy)
        assert r["dispatched"] == 1 and env.names() == ["ok.bin"] and _published(env.sink) == 1


def test_a_file_that_is_already_being_sent_is_not_sent_twice():
    with _Scan("inf") as env:
        p = env.mk("busy.bin")
        key = str(p).lower()
        state._mark_sender_uploading(key)           # the watcher or the resume is on it
        try:
            env.scan()
            env.settle()
            assert _published(env.sink) == 0
        finally:
            state._unmark_sender_uploading(key)
        env.scan()
        env.settle()
        assert _published(env.sink) == 1


def test_a_stop_during_the_scan_cuts_it_short_and_reports_incomplete():
    with _Scan("stp") as env:
        for i in range(6):
            env.mk(f"f{i}.bin", nchunks=1, fill=70 + i)
        stop = threading.Event()
        stop.set()
        r = env.scan(stop=stop)
        assert r["complete"] is False and r["dispatched"] == 0


# ── recovery mode: the inventory can be behind reality after a crash ─────────

def _remote_entry(name, parent, size, chunks=2):
    return {"name": name, "parent_id": parent, "size_bytes": size, "checksum": "x" * 64,
            "total_chunks": chunks, "extension": Path(name).suffix}


def test_recovery_adopts_what_was_really_uploaded_and_sends_only_what_was_not():
    with _Scan("rec") as env:
        a = env.mk("a.bin")
        b = env.mk("sub/b.bin")
        env.mk("new.bin")
        env.mk("sub/new2.bin")
        # Firebase has a.bin, the folder sub and sub/b.bin (uploaded before the crash);
        # the local inventory is EMPTY (its timer flush never ran).
        env.remote_inv = {
            "folders": {"F-sub": {"name": "sub", "parent_id": "root"}},
            "files": {"U-a": _remote_entry("a.bin", "root", a.stat().st_size),
                      "U-b": _remote_entry("b.bin", "F-sub", b.stat().st_size)}}
        assert env.names() == [] and env.names("folders") == []
        r = env.scan(recovery=True)
        env.settle()
        assert r["adopted"] == {"folders": 1, "files": 2}, r
        assert r["dispatched"] == 2 and r["conflicts"] == 0 and r["complete"]
        assert _published(env.sink) == 2, "only new.bin and sub/new2.bin are sent"
        inv = inventory.get_local_inventory(env.project)
        assert "U-a" in inv["files"] and "U-b" in inv["files"] and "F-sub" in inv["folders"]
        new2 = next(m for m in inv["files"].values() if m["name"] == "new2.bin")
        assert new2["parent_id"] == "F-sub", "the adopted folder is reused, not duplicated"
        assert not any(any(isinstance(v, dict) and v.get("action") == "CREATE_FOLDER" for v in pl.values())
                       for pl in env.sink), "no duplicate folder was published"


def test_without_recovery_the_same_lag_would_send_duplicates():
    """The reason recovery mode exists: the same stale inventory, scanned in
    normal mode, re-sends a file that Firebase already has."""
    with _Scan("nor") as env:
        a = env.mk("a.bin")
        env.remote_inv = {"folders": {}, "files": {"U-a": _remote_entry("a.bin", "root", a.stat().st_size)}}
        r = env.scan(recovery=False)
        env.settle()
        assert r["dispatched"] == 1 and _published(env.sink) == 1


def test_recovery_with_an_unreadable_remote_inventory_sends_nothing_and_is_incomplete():
    with _Scan("unr") as env:
        env.mk("a.bin")
        env.remote_inv = None
        r = env.scan(recovery=True)
        env.settle()
        assert r["complete"] is False and r.get("remote_unreadable") is True
        assert r["dispatched"] == 0 and _published(env.sink) == 0
        assert env.names() == []


def test_recovery_leaves_a_same_named_file_with_different_content_alone():
    with _Scan("cfl") as env:
        env.mk("a.bin", nchunks=2)
        env.remote_inv = {"folders": {}, "files": {"U-a": _remote_entry("a.bin", "root", 999999)}}
        r = env.scan(recovery=True)
        env.settle()
        assert r["adopted"]["files"] == 0 and r["conflicts"] == 1 and r["dispatched"] == 0
        assert _published(env.sink) == 0


# ── leftover staging files ──────────────────────────────────────────────────

def test_staging_leftovers_are_removed_when_stale_or_orphaned_and_kept_when_known():
    with _Scan("stg") as env:
        done_final = env.mk("done.bin")
        stale = env.mk("done.bin" + STAGING_FILE_SUFFIX)               # final exists: stale
        orphan = env.mk("ghost.bin" + STAGING_FILE_SUFFIX)             # nothing knows it
        known = env.mk("known.bin" + STAGING_FILE_SUFFIX)              # inventory knows it
        inv = inventory.get_local_inventory(env.project)
        inv["files"]["U-known"] = {"name": "known.bin", "parent_id": "root", "size_bytes": 1}
        busy = env.mk("busy.bin" + STAGING_FILE_SUFFIX)                # a download is using it
        state._mark_receiver_path(busy)
        try:
            r = env.scan(since=None)                                   # staging cleanup needs no reference
        finally:
            state._unmark_receiver_path(busy)
        assert not stale.exists() and not orphan.exists()
        assert known.exists() and busy.exists() and done_final.exists()
        assert r["staging_removed"] == 2 and r["staging_kept"] == 1


def test_staging_cleanup_never_creates_folders_in_the_inventory():
    with _Scan("stgf") as env:
        orphan = env.mk("ghostdir/inner/x.bin" + STAGING_FILE_SUFFIX)
        r = env.scan(since=None)
        assert not orphan.exists() and r["staging_removed"] == 1
        assert env.names("folders") == [], "looking a staging file up must not invent local-only folders"


if __name__ == "__main__":
    sys.exit(__import__("pytest").main([__file__, "-q"]))
