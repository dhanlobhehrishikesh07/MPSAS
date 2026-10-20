"""
tests/test_stop_closer.py
─────────────────────────
Task 6D-1: the dedicated closer (ServerThreadManager.begin_stop), the status
board and its local file (sync_engine.stop_status), and the force_stop.flag.

ServerThreadManager runs against the recording FakeCore from
test_engine_lifecycle, extended so the drain calls the progress callback the
way the real drain does.
Run with pytest, or:  python tests/test_stop_closer.py
"""
import json
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest                                                    # noqa: E402

import threads                                                   # noqa: E402
from sync_engine import stop_status                              # noqa: E402
from test_engine_lifecycle import FakeCore, REAL_CORE            # noqa: E402


class ProgressCore(FakeCore):
    """FakeCore whose drain loops like the real one: calls progress every
    poll, ends on the gate, on force, or never (until the test lets go)."""

    def drain_top_level(self, deadline, stall, force_event=None, poll=0.02, progress=None):
        self._rec("drain")
        t0 = time.monotonic()
        if self.drain_gate is None:      # nothing running: ends clean at once
            return {"result": self.drain_result, "files_left": 0, "elapsed_s": 0.0}
        while True:
            if self.drain_gate is not None and self.drain_gate.is_set():
                return {"result": self.drain_result, "files_left": 0, "elapsed_s": 0.0}
            if force_event is not None and force_event.is_set():
                self.force_seen.set()
                return {"result": "forced", "files_left": 1, "elapsed_s": round(time.monotonic() - t0, 3)}
            if progress is not None:
                progress(1, time.monotonic() - t0)
            time.sleep(0.02)


@pytest.fixture(autouse=True)
def _paths(tmp_path, monkeypatch):
    monkeypatch.setattr(stop_status, "STATUS_PATH", tmp_path / "stop_status.json")
    monkeypatch.setattr(stop_status, "FORCE_FLAG_PATH", tmp_path / "force_stop.flag")
    stop_status._last_write[0] = 0.0
    yield
    threads.core = REAL_CORE


def _running_tm(fake):
    threads.core = fake
    tm = threads.ServerThreadManager()
    tm.full_start("S")
    return tm


def _wait(cond, timeout=5.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.01)
    return cond()


# ── the closer returns at once and keeps the caller free ────────────────────

def test_begin_stop_returns_at_once_and_caller_thread_stays_free():
    fake = ProgressCore(); fake.drain_gate = threading.Event()
    tm = _running_tm(fake)
    ticks = []
    stop_ticking = threading.Event()

    def ticker():                       # stands in for the Tk main loop
        while not stop_ticking.is_set():
            ticks.append(time.monotonic()); time.sleep(0.02)
    threading.Thread(target=ticker, daemon=True).start()

    t0 = time.monotonic()
    h = tm.begin_stop()
    assert time.monotonic() - t0 < 0.5, "begin_stop must not wait for the drain"
    assert not h.done.is_set()
    assert _wait(lambda: tm.state == threads.DRAINING)
    n0 = len(ticks); time.sleep(0.4)
    assert len(ticks) - n0 >= 10, "the caller's loop must keep running during the drain"
    fake.drain_gate.set()
    assert h.done.wait(5)
    stop_ticking.set()
    assert h.error is None and h.report["drain"]["result"] == "clean"
    assert tm.state == threads.STOPPED
    assert "mark_offline" in fake.calls


def test_second_begin_stop_joins_the_running_closer():
    fake = ProgressCore(); fake.drain_gate = threading.Event()
    tm = _running_tm(fake)
    h1 = tm.begin_stop()
    assert _wait(lambda: tm.state == threads.DRAINING)
    h2 = tm.begin_stop()
    assert h2 is h1 and h1.requests == 2
    fake.drain_gate.set()
    assert h1.done.wait(5)
    assert fake.calls.count("drain") == 1 and fake.calls.count("stop_watchers") == 1, \
        "two requests must never run two stops"


def test_begin_stop_on_a_stopped_engine_does_nothing():
    fake = ProgressCore()
    threads.core = fake
    tm = threads.ServerThreadManager()
    h = tm.begin_stop()
    assert h.done.is_set() and h.report == {"result": "already_stopped"}
    assert "mark_offline" not in fake.calls and "drain" not in fake.calls


def test_a_new_closer_can_run_after_the_first_finished():
    fake = ProgressCore()
    tm = _running_tm(fake)
    h1 = tm.begin_stop(); assert h1.done.wait(5)
    tm.full_start("S")
    h2 = tm.begin_stop(); assert h2.done.wait(5)
    assert h2 is not h1 and h2.requests == 1


def test_closer_failure_is_reported_not_lost():
    fake = ProgressCore(); fake.fail = {"mark_offline"}
    tm = _running_tm(fake)
    h = tm.begin_stop()
    assert h.done.wait(5)
    assert h.error and "mark_offline" in h.error


# ── force: the shout, and the flag file ─────────────────────────────────────

def test_force_stop_ends_a_drain_started_by_the_closer():
    fake = ProgressCore(); fake.drain_gate = threading.Event()
    tm = _running_tm(fake)
    h = tm.begin_stop()
    assert _wait(lambda: tm.state == threads.DRAINING)
    assert tm.request_force_stop() is True
    assert h.done.wait(5)
    assert h.report["drain"]["result"] == "forced" and fake.force_seen.is_set()


def test_force_flag_file_ends_the_drain_within_a_second_and_is_removed():
    fake = ProgressCore(); fake.drain_gate = threading.Event()   # never opened
    tm = _running_tm(fake)
    h = tm.begin_stop()
    assert _wait(lambda: tm.state == threads.DRAINING)
    t0 = time.monotonic()
    assert stop_status.request_force_flag() is True
    assert h.done.wait(5)
    assert time.monotonic() - t0 < 1.0
    assert h.report["drain"]["result"] == "forced"
    assert not stop_status.force_flag_present(), "the flag must be consumed"


def test_a_stale_force_flag_from_an_old_stop_does_not_force_the_next_stop():
    fake = ProgressCore(); fake.drain_gate = threading.Event()
    tm = _running_tm(fake)
    stop_status.request_force_flag()                 # left over from an earlier cut
    h = tm.begin_stop()
    assert _wait(lambda: tm.state == threads.DRAINING)
    time.sleep(0.3)
    assert not h.done.is_set(), "a stale flag must not force a fresh stop"
    fake.drain_gate.set()
    assert h.done.wait(5)
    assert h.report["drain"]["result"] == "clean"


# ── the status board and its file ───────────────────────────────────────────

def test_status_board_follows_the_stop_and_the_file_matches():
    fake = ProgressCore(); fake.drain_gate = threading.Event()
    tm = _running_tm(fake)
    h = tm.begin_stop()
    assert _wait(lambda: tm.stop_status()["phase"] == "draining" and tm.stop_status()["files_left"] == 1)
    b = tm.stop_status()
    assert b["state"] == "DRAINING" and b["result"] == ""
    assert _wait(lambda: (stop_status.read_file() or {}).get("phase") == "draining")
    on_disk = stop_status.read_file()
    assert on_disk["stop_id"] == b["stop_id"] and on_disk["state"] == "DRAINING"
    fake.drain_gate.set()
    assert h.done.wait(5)
    done = stop_status.read_file()
    assert done["phase"] == "done" and done["result"] == "clean" and done["state"] == "STOPPED"
    assert done["stop_id"] == b["stop_id"]
    assert tm.stop_status()["state"] == "STOPPED"


def test_status_file_reports_the_forced_result_and_files_left():
    fake = ProgressCore(); fake.drain_gate = threading.Event()
    tm = _running_tm(fake)
    h = tm.begin_stop()
    assert _wait(lambda: tm.state == threads.DRAINING)
    tm.request_force_stop(); assert h.done.wait(5)
    done = stop_status.read_file()
    assert done["result"] == "forced" and done["files_left"] == 1


def test_every_stop_gets_its_own_id():
    fake = ProgressCore()
    tm = _running_tm(fake)
    tm.begin_stop().done.wait(5); a = stop_status.read_file()["stop_id"]
    time.sleep(0.01)
    tm.full_start("S"); tm.begin_stop().done.wait(5); b = stop_status.read_file()["stop_id"]
    assert a != b


# ── the board module on its own ─────────────────────────────────────────────

def test_status_file_is_written_atomically_and_throttled(monkeypatch):
    stop_status.begin("DRAINING", 30.0)
    first = stop_status.read_file()
    assert first["phase"] == "intake_closed" and first["deadline_s"] == 30.0
    assert not (stop_status.STATUS_PATH.with_name("stop_status.json.tmp")).exists()
    stop_status.update(write=False, files_left=7)            # inside the interval: not written
    assert stop_status.read_file()["files_left"] == 0
    stop_status.update(write=True, phase="draining")         # a phase change always writes
    assert stop_status.read_file()["files_left"] == 7


def test_read_file_is_none_for_missing_or_broken_file(tmp_path):
    assert stop_status.read_file() is None
    stop_status.STATUS_PATH.write_text("{not json", encoding="utf-8")
    assert stop_status.read_file() is None


def test_unwritable_status_path_never_stops_a_stop(monkeypatch, tmp_path):
    monkeypatch.setattr(stop_status, "STATUS_PATH", tmp_path / "no_such_dir" / "s.json")
    fake = ProgressCore()
    tm = _running_tm(fake)
    h = tm.begin_stop()
    assert h.done.wait(5) and h.error is None


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
