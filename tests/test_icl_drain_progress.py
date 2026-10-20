"""
tests/test_icl_drain_progress.py
────────────────────────────────
Task 6D-1: the ICL doors. The shutdown and restart handlers hand the stop to
the thread manager's closer and only watch it; the loader injects a throttled
progress reporter; a start command is unchanged.

A fake thread manager and a fake Firebase reference are used; no network.
Run with pytest, or:  python tests/test_icl_drain_progress.py
"""
import os
import sys
import threading
import time
import types

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

try:                                    # the sandbox has no firebase_admin
    import firebase_admin               # noqa: F401
except ImportError:
    fb = types.ModuleType("firebase_admin")
    fb.db = types.SimpleNamespace(reference=lambda path: None)
    sys.modules["firebase_admin"] = fb

import pytest                                                    # noqa: E402

import icl_loader                                                # noqa: E402
from icl_handlers import (shutdown_server_instance as shutdown,  # noqa: E402
                          restart_server_instance as restart,
                          start_server_instance as start)


class FakeHandle:
    def __init__(self, requests=1):
        self.done = threading.Event()
        self.report = None
        self.error = None
        self.requests = requests


class FakeTM:
    def __init__(self, state="RUNNING", server_name="S"):
        self.state = state
        self.server_name = server_name
        self.begin_calls = []
        self.handle = FakeHandle()
        self.started = []
        self.board = {"state": "DRAINING", "phase": "draining", "files_left": 3,
                      "elapsed_s": 1.0, "deadline_s": 30.0}

    def is_running(self):               return self.state in ("STARTING", "RUNNING")
    def stop_status(self):              return dict(self.board)
    def full_start(self, name):         self.started.append(name); self.state = "RUNNING"

    def begin_stop(self, **kw):
        self.begin_calls.append(kw)
        return self.handle

    def finish_later(self, delay, drain=None):
        def _f():
            time.sleep(delay)
            self.handle.report = {"drain": drain or {"result": "clean", "files_left": 0}}
            self.state = "STOPPED"
            self.handle.done.set()
        threading.Thread(target=_f, daemon=True).start()


# ── shutdown handler ────────────────────────────────────────────────────────

def test_already_stopped_is_a_no_op_and_starts_no_closer():
    tm = FakeTM(state="STOPPED")
    r = shutdown.execute({}, tm)
    assert r["status"] == "success" and "already stopped" in r["msg"]
    assert tm.begin_calls == []


def test_handler_reports_progress_while_the_drain_runs_then_returns_success():
    tm = FakeTM(); reports = []
    tm.finish_later(1.3)
    r = shutdown.execute({"_report_progress": reports.append}, tm)
    assert r["status"] == "success"
    assert len(reports) >= 1 and reports[0]["files_left"] == 3 and reports[0]["phase"] == "draining"
    assert tm.begin_calls == [{}], "no drain argument: the saved wall rule must be used"


def test_wait_for_stop_reports_about_every_poll():
    tm = FakeTM(); reports = []
    tm.finish_later(0.5)
    shutdown.wait_for_stop(tm.handle, tm, reports.append, poll_s=0.05)
    assert len(reports) >= 5


def test_a_stop_during_a_stop_joins_it_and_waits_for_the_end():
    tm = FakeTM(state="DRAINING"); tm.handle = FakeHandle(requests=2)
    tm.finish_later(0.3)
    t0 = time.monotonic()
    r = shutdown.execute({}, tm)
    assert r["status"] == "success" and time.monotonic() - t0 >= 0.25, "must wait for the running stop"


def test_a_cut_drain_is_named_in_the_result_message():
    tm = FakeTM()
    tm.finish_later(0.1, drain={"result": "forced", "files_left": 4})
    r = shutdown.execute({}, tm)
    assert r["status"] == "success" and "forced" in r["msg"] and "4 file" in r["msg"]


def test_closer_error_becomes_a_failed_result():
    tm = FakeTM(); tm.handle.error = "boom"; tm.handle.done.set()
    r = shutdown.execute({}, tm)
    assert r["status"] == "failed" and "boom" in r["msg"]


@pytest.mark.parametrize("args,expected", [
    ({"drain_mode": "until_done"}, {"drain_deadline_s": None}),
    ({"drain_deadline_s": 60}, {"drain_deadline_s": 60.0}),
    ({"drain_deadline_s": 12.5}, {"drain_deadline_s": 12.5}),
    ({"drain_deadline_s": 0}, {}),
    ({"drain_deadline_s": -5}, {}),
    ({"drain_deadline_s": True}, {}),
    ({"drain_deadline_s": "soon"}, {}),
    ({}, {}),
])
def test_optional_drain_setting_in_the_command(args, expected):
    tm = FakeTM(); tm.handle.done.set()
    shutdown.execute(dict(args), tm)
    assert tm.begin_calls == [expected]


# ── restart handler ─────────────────────────────────────────────────────────

def test_restart_stops_through_the_closer_then_starts():
    tm = FakeTM(); tm.finish_later(0.2)
    r = restart.execute({"_report_progress": lambda b: None}, tm)
    assert r["status"] == "success" and tm.begin_calls == [{}] and tm.started == ["S"]


def test_restart_does_not_start_if_the_stop_failed():
    tm = FakeTM(); tm.handle.error = "boom"; tm.handle.done.set()
    r = restart.execute({}, tm)
    assert r["status"] == "failed" and tm.started == []


def test_restart_of_a_stopped_engine_only_starts():
    tm = FakeTM(state="STOPPED")
    r = restart.execute({}, tm)
    assert r["status"] == "success" and tm.begin_calls == [] and tm.started == ["S"]


# ── start handler is unchanged ──────────────────────────────────────────────

def test_start_handler_ignores_the_injected_reporter():
    tm = FakeTM(state="STOPPED", server_name="")
    r = start.execute({"_report_progress": lambda b: None, "_device_name": "dev1"}, tm)
    assert r["status"] == "success" and tm.started == ["dev1"]


# ── the loader's reporter and wiring ────────────────────────────────────────

class FakeRef:
    def __init__(self, fail=False):
        self.updates = []; self.fail = fail

    def update(self, d):
        if self.fail:
            raise RuntimeError("offline")
        self.updates.append(d)


def test_progress_reporter_writes_at_most_once_per_interval():
    ref = FakeRef(); now = [0.0]
    rep = icl_loader.make_progress_reporter(ref, min_interval_s=2.0, clock=lambda: now[0])
    snap = {"state": "DRAINING", "phase": "draining", "files_left": 3, "elapsed_s": 1.0,
            "deadline_s": 30.0, "secret_extra": "x"}
    assert rep(snap) is True
    now[0] = 0.5;  assert rep(snap) is False
    now[0] = 1.9;  assert rep(snap) is False
    now[0] = 2.1;  assert rep(snap) is True
    assert len(ref.updates) == 2
    assert set(ref.updates[0]["progress"]) == {"state", "phase", "files_left", "elapsed_s", "deadline_s"}


def test_a_failed_progress_write_is_swallowed():
    rep = icl_loader.make_progress_reporter(FakeRef(fail=True), min_interval_s=0)
    assert rep({"state": "DRAINING"}) is False


def test_loader_injects_reporter_and_clears_progress_at_the_end(monkeypatch):
    ref = FakeRef()
    monkeypatch.setattr(icl_loader.db, "reference", lambda path: ref, raising=False)
    icl_loader._active_handle = {"device_name": "dev1"}
    icl_loader._last_processed_id.clear()
    tm = FakeTM(); tm.finish_later(1.3)
    ev = types.SimpleNamespace(path="/", data={"status": "pending", "action": "shutdown_server_instance",
                                               "args": {}, "cmd_id": "c1"})
    icl_loader._process_instance_command(ev, tm)
    kinds = [list(u) for u in ref.updates]
    assert ["status"] == kinds[0]                                   # in_progress first
    assert any("progress" in u and isinstance(u["progress"], dict) for u in ref.updates), \
        "the loader's reporter must reach the handler"
    final = ref.updates[-1]
    assert final["status"] == "success" and final["progress"] is None


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
