"""
tests/test_engine_lifecycle.py
──────────────────────────────
Task 6A: ServerThreadManager state machine and ordered stop / start, the
drain results in sync_engine.lifecycle, and sync_engine.engine_settings.

ServerThreadManager is tested against a recording fake of the `core` facade,
so the ORDER of the steps is what is asserted. The pools in the drain tests
are real ElasticWorkerPool objects.
Run with pytest, or:  python tests/test_engine_lifecycle.py
"""
import json
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import threads                                                    # noqa: E402
from sync_engine import engine_settings, lifecycle, transfer_control   # noqa: E402
from sync_engine.worker_pool import ElasticWorkerPool            # noqa: E402
from sync_engine.thread_registry import ThreadRegistry            # noqa: E402


def _wait(cond, timeout=5.0, step=0.01):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(step)
    return cond()


# ── recording fake of the core facade ───────────────────────────────────────

class FakeCore:
    FLEET_POOL_KEY = "fleet-key"

    def __init__(self, drain_result="clean"):
        self.calls = []
        self.LIVE_STATE = {"projects": {}}
        self.PROJECT_SYNC_STATE = {}
        self.drain_result = drain_result
        self.pending_n = 0              # what pending_count() reports
        self.unclean = False            # what begin_run() reports
        self.scan_complete = True       # what run_catch_up() reports
        self.end_run_args = []
        self.catch_up_args = []
        self.drain_gate = None          # Event: drain blocks until it is set
        self.fail = set()               # names of steps that raise
        self.force_seen = threading.Event()

    def _rec(self, name):
        self.calls.append(name)
        if name in self.fail:
            raise RuntimeError(f"{name} failed on purpose")

    def ensure_dirs(self):                  self._rec("ensure_dirs")
    def register_server(self, n):           self._rec("register_server")
    def mark_online(self, n):               self._rec("mark_online")
    def mark_offline(self, n):              self._rec("mark_offline")
    def reopen_pools(self):                 self._rec("reopen_pools")
    def start_monitor(self, k):             self._rec("start_monitor")
    def stop_monitor(self, *a, **k):        self._rec("stop_monitor")
    def start_infrastructure_stream(self, n): self._rec("start_stream")
    def stop_all_streams(self):             self._rec("stop_streams")
    # task 6D-5: the stop closes the listeners on their own thread, then flushes
    def close_listeners(self):              self._rec("close_listeners")
    def flush_dirty_checkpoints(self):      self._rec("flush_checkpoints")
    def stop_project_watchers(self):        self._rec("stop_watchers")
    def begin_run(self, n):
        self._rec("begin_run")
        return {"unclean": self.unclean, "first_run": False, "scan_since": 100.0}
    def end_run(self, complete=True):
        self._rec("end_run")
        self.end_run_args.append(complete)
    def run_recovery_reconciliation(self, proj):  self._rec("recovery_reconcile")
    def run_catch_up(self, proj, stop_event, since=None, mode="since_last_run", recovery=False):
        self._rec("catch_up")
        self.catch_up_args.append((proj, since, mode, recovery))
        return {"complete": self.scan_complete}
    def resolve_catch_up(self):             return "since_last_run"
    def replay_journal(self, proj):         self._rec("replay")
    def subscribe_project_streams(self, proj, ev): self._rec("subscribe")
    def start_project_watcher(self, proj, ev): self._rec("start_watcher")
    def load_pending(self):                 self._rec("load_pending"); return self.pending_n
    def pending_count(self):                return self.pending_n
    def save_pending(self):                 self._rec("save_pending")
    def resume_pending(self, stop_event=None): self._rec("resume_pending")
    def close_top_level_pools(self):
        self._rec("close_top_level")
        return {"SYNC_DISPATCH_POOL": [1, 2], "DOWNLOAD_POOL": []}
    def hard_stage(self):
        self._rec("hard_stage")
        return {"stragglers": {}}
    def close_all_pools(self):
        self._rec("close_all_pools")
        return [{"pool": "x", "dropped_tasks": [], "finished": True}]
    def resolve_drain(self, d, s):
        return (30.0, 120.0) if d is threads._UNSET else (d, s)
    def drain_top_level(self, deadline, stall, force_event=None, **kw):
        self._rec("drain")
        if self.drain_gate is not None:
            while not self.drain_gate.wait(0.02):
                if force_event is not None and force_event.is_set():
                    self.force_seen.set()
                    return {"result": "forced", "files_left": 1, "elapsed_s": 0.0}
        return {"result": self.drain_result, "files_left": 0, "elapsed_s": 0.0}


def _tm(fake):
    threads.core = fake
    return threads.ServerThreadManager()


def _restore(real_core):
    threads.core = real_core


REAL_CORE = threads.core


def _with(fake):
    class _Ctx:
        def __enter__(self):
            threads.core = fake
            return threads.ServerThreadManager()

        def __exit__(self, *a):
            threads.core = REAL_CORE
            return False
    return _Ctx()


START_ORDER = ["ensure_dirs", "register_server", "begin_run", "reopen_pools", "load_pending",
               "start_monitor", "mark_online", "start_stream"]
# Task 6D-5: close_listeners runs on its own thread beside the drain, so its place
# in the list is not fixed. The fixed order is below; _fixed() takes it out and the
# tests check separately that it ran and finished before the checkpoint flush.
STOP_ORDER_CLEAN = ["stop_watchers", "close_top_level", "drain",
                    "close_all_pools", "save_pending", "stop_monitor", "flush_checkpoints", "end_run"]


def _fixed(calls):
    return [c for c in calls if c != "close_listeners"]


def test_start_order_is_pools_then_monitor_then_online_then_intake():
    fake = FakeCore()
    with _with(fake) as tm:
        assert tm.state == threads.STOPPED
        tm.full_start("S1")
        assert tm.state == threads.RUNNING and tm.is_running()
        assert fake.calls == START_ORDER, fake.calls
        tm.full_stop()
    assert tm.state == threads.STOPPED


def test_stop_order_is_intake_then_top_pools_then_drain_then_pools_then_monitor_last():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        fake.calls.clear()
        rep = tm.full_stop()
        assert _fixed(fake.calls) == STOP_ORDER_CLEAN + ["mark_offline"], fake.calls
        assert fake.calls.count("close_listeners") == 1
        assert fake.calls.index("close_listeners") < fake.calls.index("flush_checkpoints")
        assert "hard_stage" not in fake.calls, "hard stage only when the drain was not clean"
        assert rep["not_started"] == {"SYNC_DISPATCH_POOL": 2, "DOWNLOAD_POOL": 0}
        assert rep["drain"]["result"] == "clean"
        assert tm.last_stop_report is rep


def test_hard_stage_runs_when_the_drain_ends_on_deadline_stall_or_force():
    for result in ("deadline", "stall", "forced"):
        fake = FakeCore(drain_result=result)
        with _with(fake) as tm:
            tm.full_start("S1")
            fake.calls.clear()
            rep = tm.stop()
            i = fake.calls.index("hard_stage")
            assert fake.calls.index("drain") < i < fake.calls.index("close_all_pools"), result
            assert rep["drain"]["result"] == result


def test_pending_list_is_loaded_before_intake_and_resumed_on_its_own_thread():
    fake = FakeCore()
    fake.pending_n = 3
    with _with(fake) as tm:
        tm.full_start("S1")
        assert _wait(lambda: "resume_pending" in fake.calls), "resume must run when entries are pending"
        assert fake.calls.index("load_pending") < fake.calls.index("start_stream"), \
            "the list is loaded before intake opens"
        assert fake.calls.index("start_stream") < fake.calls.index("resume_pending"), \
            "resume runs after intake is open"
        assert tm.state == threads.RUNNING, "start does not wait for the resume"
        tm.full_stop()


def test_no_resume_thread_when_nothing_is_pending():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        time.sleep(0.2)
        assert "resume_pending" not in fake.calls
        tm.full_stop()


def test_run_marker_is_armed_first_and_cleared_last():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        assert fake.calls.index("begin_run") < fake.calls.index("reopen_pools")
        fake.calls.clear()
        tm.full_stop()
        c = fake.calls
        assert c[-2:] == ["end_run", "mark_offline"], "end_run is the last step of the stop itself"
        assert c.index("stop_monitor") < c.index("end_run") and c.index("save_pending") < c.index("end_run")


def test_end_run_is_not_called_when_the_engine_never_stopped_cleanly():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        assert "end_run" not in fake.calls, "the marker stays armed while the engine runs"
        tm.full_stop()


def test_project_start_runs_replay_then_scan_and_reports_complete():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        fake.calls.clear()
        tm._init_project("ProjA")
        assert _wait(lambda: "catch_up" in fake.calls)
        assert fake.calls.index("replay") < fake.calls.index("catch_up")
        assert "recovery_reconcile" not in fake.calls, "no recovery after a clean stop"
        assert fake.catch_up_args[0] == ("ProjA", 100.0, "since_last_run", False)
        assert _wait(lambda: tm._scan_status.get("ProjA") == "complete")
        fake.calls.clear()
        tm.full_stop()
        assert fake.end_run_args[-1] is True


def test_recovery_mode_runs_reconciliation_before_the_scan():
    fake = FakeCore()
    fake.unclean = True
    with _with(fake) as tm:
        tm.full_start("S1")
        fake.calls.clear()
        tm._init_project("ProjA")
        assert _wait(lambda: "catch_up" in fake.calls)
        c = fake.calls
        assert c.index("replay") < c.index("recovery_reconcile") < c.index("catch_up")
        assert fake.catch_up_args[0][3] is True, "the scan is told it is in recovery mode"
        tm.full_stop()


def test_an_incomplete_scan_keeps_the_watermark_back():
    fake = FakeCore()
    fake.scan_complete = False
    with _with(fake) as tm:
        tm.full_start("S1")
        tm._init_project("ProjA")
        assert _wait(lambda: tm._scan_status.get("ProjA") == "incomplete")
        tm.full_stop()
        assert fake.end_run_args[-1] is False


def test_a_scan_that_raises_counts_as_incomplete_and_does_not_stop_anything():
    fake = FakeCore()
    fake.fail = {"catch_up"}
    with _with(fake) as tm:
        tm.full_start("S1")
        tm._init_project("ProjA")
        assert _wait(lambda: tm._scan_status.get("ProjA") == "incomplete")
        tm.full_stop()
        assert tm.state == threads.STOPPED and fake.end_run_args[-1] is False


def test_pending_list_is_saved_after_the_pools_close_and_before_the_monitor_stops():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        fake.calls.clear()
        tm.full_stop()
        c = fake.calls
        assert c.index("close_all_pools") < c.index("save_pending") < c.index("stop_monitor")


def test_a_failing_pending_save_does_not_stop_the_rest_of_the_stop():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        fake.calls.clear()
        fake.fail = {"save_pending"}
        rep = tm.full_stop()
        assert tm.state == threads.STOPPED
        assert "stop_monitor" in fake.calls and "mark_offline" in fake.calls
        assert isinstance(rep["pending"], dict) and "error" in rep["pending"], \
            "a failed save must stay visible in the stop report"
        fake.fail = set()
        fake.calls.clear()
        tm.full_start("S1")
        rep2 = tm.full_stop()
        assert rep2["pending"] is None, "a successful save with nothing pending reports no file"


def test_stop_when_already_stopped_does_nothing():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.stop()
        tm.full_start("S1")
        tm.stop()
        n = len(fake.calls)
        tm.stop()
        tm.stop()
        assert len(fake.calls) == n, "a second stop must not run the sequence again"


def test_start_when_already_running_is_ignored():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        n_monitor = fake.calls.count("start_monitor")
        tm.start("S1")
        assert fake.calls.count("start_monitor") == n_monitor
        tm.full_stop()


def test_a_failing_step_does_not_stop_the_rest_of_the_stop():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        fake.calls.clear()
        fake.fail = {"stop_watchers", "close_top_level"}
        rep = tm.full_stop()
        assert tm.state == threads.STOPPED
        for needed in ("close_listeners", "drain", "close_all_pools", "stop_monitor", "mark_offline"):
            assert needed in fake.calls, needed
        assert "error" in rep["watchers"]


def test_failed_start_rolls_back_and_the_next_start_works():
    fake = FakeCore()
    with _with(fake) as tm:
        fake.fail = {"mark_online"}
        try:
            tm.full_start("S1")
            assert False, "mark_online failure must propagate to the caller"
        except RuntimeError:
            pass
        assert tm.state == threads.STOPPED
        assert "stop_monitor" in fake.calls, "monitor started before the failure must be stopped"
        fake.fail = set()
        fake.calls.clear()
        tm.full_start("S1")
        assert tm.state == threads.RUNNING and fake.calls == START_ORDER
        tm.full_stop()


def test_start_during_a_drain_waits_for_the_stop_and_two_engines_never_overlap():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        fake.calls.clear()
        fake.drain_gate = threading.Event()
        t_stop = threading.Thread(target=tm.full_stop)
        t_stop.start()
        assert _wait(lambda: tm.state == threads.DRAINING)
        assert tm.is_running() is False, "DRAINING answers False, like the old stop flag"
        t_start = threading.Thread(target=tm.full_start, args=("S1",))
        t_start.start()
        time.sleep(0.4)
        assert t_start.is_alive(), "start must wait for the stop to finish"
        assert "start_monitor" not in fake.calls, "no second engine while the first drains"
        assert tm.state == threads.DRAINING
        fake.drain_gate.set()
        t_stop.join(5)
        t_start.join(5)
        assert not t_stop.is_alive() and not t_start.is_alive()
        assert tm.state == threads.RUNNING
        assert fake.calls.index("mark_offline") < fake.calls.index("start_monitor")
        fake.drain_gate = None
        tm.full_stop()


def test_two_stops_at_once_run_the_sequence_once():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        fake.calls.clear()
        fake.drain_gate = threading.Event()
        ts = [threading.Thread(target=tm.stop) for _ in range(3)]
        for t in ts:
            t.start()
        assert _wait(lambda: tm.state == threads.DRAINING)
        time.sleep(0.2)
        fake.drain_gate.set()
        for t in ts:
            t.join(5)
        assert fake.calls.count("drain") == 1 and fake.calls.count("close_all_pools") == 1


def test_force_stop_ends_the_drain_wait_and_goes_to_the_hard_stage():
    fake = FakeCore()
    with _with(fake) as tm:
        assert tm.request_force_stop() is False, "ignored when nothing is draining"
        tm.full_start("S1")
        assert tm.request_force_stop() is False
        fake.calls.clear()
        fake.drain_gate = threading.Event()          # never set: only force can end it
        t = threading.Thread(target=tm.full_stop)
        t.start()
        assert _wait(lambda: tm.state == threads.DRAINING)
        assert tm.request_force_stop() is True
        t.join(5)
        assert not t.is_alive() and fake.force_seen.is_set()
        assert "hard_stage" in fake.calls
        assert tm.last_stop_report["drain"]["result"] == "forced"


def test_restart_is_one_full_stop_then_one_full_start():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.full_start("S1")
        fake.calls.clear()
        tm.restart()
        assert _fixed(fake.calls) == STOP_ORDER_CLEAN + ["mark_offline"] + START_ORDER, fake.calls
        assert tm.state == threads.RUNNING
        tm.full_stop()


def test_restart_from_stopped_just_starts():
    fake = FakeCore()
    with _with(fake) as tm:
        tm.restart("S9")
        assert fake.calls == START_ORDER and tm.server_name == "S9"
        tm.full_stop()


def test_stop_arguments_reach_the_drain():
    fake = FakeCore()
    seen = {}
    orig = fake.drain_top_level

    def spy(deadline, stall, force_event=None, **kw):
        seen["args"] = (deadline, stall)
        return orig(deadline, stall, force_event)
    fake.drain_top_level = spy
    with _with(fake) as tm:
        tm.full_start("S1")
        tm.stop(drain_deadline_s=7, stall_guard_s=3)
        assert seen["args"] == (7, 3)
        tm.full_start("S1")
        tm.stop()
        assert seen["args"] == (30.0, 120.0)
        tm.full_start("S1")
        tm.stop(drain_deadline_s=None)
        assert seen["args"][0] is None


# ── engine settings ──────────────────────────────────────────────────────────

def _settings_path(tmp_path, monkeypatch):
    p = tmp_path / "engine_settings.json"
    monkeypatch.setattr(engine_settings, "SETTINGS_PATH", p)
    return p


def test_settings_defaults_when_no_file(tmp_path, monkeypatch):
    _settings_path(tmp_path, monkeypatch)
    assert engine_settings.resolve_drain() == (30.0, 120.0)


def test_settings_custom_seconds_and_until_done(tmp_path, monkeypatch):
    p = _settings_path(tmp_path, monkeypatch)
    p.write_text(json.dumps({"drain_mode": "seconds", "drain_deadline_s": 75, "stall_guard_s": 40}))
    assert engine_settings.resolve_drain() == (75.0, 40.0)
    p.write_text(json.dumps({"drain_mode": "until_done", "drain_deadline_s": 75}))
    assert engine_settings.resolve_drain() == (None, 120.0)


def test_settings_explicit_arguments_win_over_the_file(tmp_path, monkeypatch):
    p = _settings_path(tmp_path, monkeypatch)
    p.write_text(json.dumps({"drain_mode": "until_done"}))
    assert engine_settings.resolve_drain(10, 5) == (10.0, 5.0)
    p.write_text(json.dumps({"drain_mode": "seconds", "drain_deadline_s": 20}))
    assert engine_settings.resolve_drain(None) == (None, 120.0)
    assert engine_settings.resolve_drain(15, 0) == (15.0, None), "stall guard 0 means off"
    assert engine_settings.resolve_drain(15, None) == (15.0, None)


def test_catch_up_setting_modes_and_fallback(tmp_path, monkeypatch):
    p = _settings_path(tmp_path, monkeypatch)
    assert engine_settings.resolve_catch_up() == "since_last_run"
    for mode in ("since_last_run", "all", "off"):
        p.write_text(json.dumps({"catch_up_scan": mode}))
        assert engine_settings.resolve_catch_up() == mode
    for bad in ("sometimes", 5, None, True):
        p.write_text(json.dumps({"catch_up_scan": bad}))
        assert engine_settings.resolve_catch_up() == "since_last_run", bad
    engine_settings.save({"catch_up_scan": "off"})
    assert engine_settings.resolve_catch_up() == "off"


def test_settings_bad_files_fall_back_to_defaults(tmp_path, monkeypatch):
    p = _settings_path(tmp_path, monkeypatch)
    for bad in ("not json", "[1, 2]", json.dumps({"drain_deadline_s": -5, "drain_mode": "weird",
                                                    "stall_guard_s": "x"}),
                json.dumps({"drain_deadline_s": True})):
        p.write_text(bad)
        assert engine_settings.resolve_drain() == (30.0, 120.0), bad


def test_settings_save_is_atomic_and_round_trips(tmp_path, monkeypatch):
    p = _settings_path(tmp_path, monkeypatch)
    engine_settings.save({"drain_mode": "until_done", "drain_deadline_s": 90, "stall_guard_s": 0})
    assert not (tmp_path / "engine_settings.json.tmp").exists()
    assert json.loads(p.read_text()) == {"drain_mode": "until_done", "drain_deadline_s": 90,
                                         "stall_guard_s": 0, "catch_up_scan": "since_last_run"}
    assert engine_settings.resolve_drain() == (None, None)


# ── drain results with real pools ────────────────────────────────────────────

class _Pools:
    """Replaces lifecycle._pools with two real pools for one test."""
    def __init__(self, monkeypatch, top_n=2, chunk_n=2):
        self.top = ElasticWorkerPool("T_TOP", top_n, registry=ThreadRegistry())
        self.chunk = ElasticWorkerPool("T_CHUNK", chunk_n, registry=ThreadRegistry())
        monkeypatch.setattr(lifecycle, "_pools", lambda: ([self.top], [self.chunk]))
        transfer_control.reset()

    def done(self):
        transfer_control.reset()
        self.top.shutdown(deadline_s=1, grace_s=0.2)
        self.chunk.shutdown(deadline_s=1, grace_s=0.2)


def test_drain_is_clean_when_files_finish_in_time(monkeypatch):
    p = _Pools(monkeypatch)
    p.top.submit(time.sleep, 0.3)
    assert _wait(lambda: p.top.active_count == 1)
    rep = lifecycle.drain_top_level(deadline_s=5, stall_guard_s=None)
    assert rep["result"] == "clean" and rep["files_left"] == 0
    p.done()


def test_drain_reports_deadline(monkeypatch):
    p = _Pools(monkeypatch)
    release = threading.Event()
    p.top.submit(release.wait)
    assert _wait(lambda: p.top.active_count == 1)
    t0 = time.monotonic()
    rep = lifecycle.drain_top_level(deadline_s=0.4, stall_guard_s=None)
    assert rep["result"] == "deadline" and rep["files_left"] == 1
    assert 0.35 <= time.monotonic() - t0 < 2.0
    release.set()
    p.done()


def test_drain_wait_until_done_waits_as_long_as_it_takes(monkeypatch):
    p = _Pools(monkeypatch)
    p.top.submit(time.sleep, 0.8)
    assert _wait(lambda: p.top.active_count == 1)
    t0 = time.monotonic()
    rep = lifecycle.drain_top_level(deadline_s=None, stall_guard_s=None)
    assert rep["result"] == "clean" and time.monotonic() - t0 >= 0.7
    p.done()


def test_stall_guard_ends_a_wait_until_done_drain_when_no_bytes_move(monkeypatch):
    p = _Pools(monkeypatch)
    release = threading.Event()
    p.top.submit(release.wait)
    assert _wait(lambda: p.top.active_count == 1)
    t0 = time.monotonic()
    rep = lifecycle.drain_top_level(deadline_s=None, stall_guard_s=0.4)
    assert rep["result"] == "stall"
    assert time.monotonic() - t0 < 2.0
    release.set()
    p.done()


def test_progress_keeps_the_stall_guard_quiet(monkeypatch):
    p = _Pools(monkeypatch)
    stop = threading.Event()

    def worker():
        while not stop.is_set():
            time.sleep(0.1)
            transfer_control.note_progress()
    p.top.submit(worker)
    assert _wait(lambda: p.top.active_count == 1)
    threading.Timer(1.2, stop.set).start()
    rep = lifecycle.drain_top_level(deadline_s=None, stall_guard_s=0.5)
    assert rep["result"] == "clean", "bytes were moving the whole time"
    p.done()


def test_drain_reports_forced(monkeypatch):
    p = _Pools(monkeypatch)
    release = threading.Event()
    p.top.submit(release.wait)
    assert _wait(lambda: p.top.active_count == 1)
    force = threading.Event()
    threading.Timer(0.2, force.set).start()
    rep = lifecycle.drain_top_level(deadline_s=None, stall_guard_s=None, force_event=force)
    assert rep["result"] == "forced"
    release.set()
    p.done()


def test_drain_calls_the_progress_callback(monkeypatch):
    p = _Pools(monkeypatch)
    p.top.submit(time.sleep, 0.5)
    assert _wait(lambda: p.top.active_count == 1)
    seen = []
    lifecycle.drain_top_level(deadline_s=5, stall_guard_s=None,
                              progress=lambda left, el: seen.append((left, el)))
    assert seen and all(left >= 1 for left, _ in seen)
    p.done()


def test_close_top_level_pools_returns_and_logs_queued_files(monkeypatch):
    p = _Pools(monkeypatch, top_n=1)
    release = threading.Event()
    p.top.submit(release.wait)
    assert _wait(lambda: p.top.active_count == 1)
    for i in range(3):
        p.top.submit(lambda i=i: None)
    dropped = lifecycle.close_top_level_pools()
    assert len(dropped["T_TOP"]) == 3
    assert p.top.submit(lambda: None) is False
    assert p.chunk.submit(lambda: None) is True, "chunk pools stay open for running files"
    release.set()
    p.done()


def test_hard_stage_sets_the_abort_flag_and_reopen_clears_it(monkeypatch):
    p = _Pools(monkeypatch)
    assert not transfer_control.ABORT.is_set()
    rep = lifecycle.hard_stage(grace_s=0.5)
    assert transfer_control.ABORT.is_set() and rep["stragglers"] == {}
    lifecycle.close_all_pools(grace_s=0.3)
    lifecycle.reopen_pools()
    assert not transfer_control.ABORT.is_set()
    assert p.top.submit(lambda: None) is True and p.chunk.submit(lambda: None) is True
    p.done()


def test_hard_stage_names_a_straggler_it_cannot_stop(monkeypatch):
    p = _Pools(monkeypatch)
    release = threading.Event()
    p.top.submit(release.wait)
    assert _wait(lambda: p.top.active_count == 1)
    rep = lifecycle.hard_stage(grace_s=0.3)
    assert rep["stragglers"] == {"T_TOP": 1}
    release.set()
    p.done()


def test_close_all_pools_then_reopen_round_trip(monkeypatch):
    p = _Pools(monkeypatch)
    reports = lifecycle.close_all_pools(grace_s=0.5)
    assert [r["pool"] for r in reports] == ["T_CHUNK", "T_TOP"], "chunk pools first"
    assert p.top.worker_count == 0 and p.chunk.worker_count == 0
    lifecycle.reopen_pools()
    assert _wait(lambda: p.top.worker_count == 2 and p.chunk.worker_count == 2)
    p.done()


def test_the_core_facade_exports_the_lifecycle_api():
    import core
    for name in ("reopen_pools", "close_top_level_pools", "drain_top_level", "hard_stage",
                 "close_all_pools", "resolve_drain", "load_engine_settings",
                 "save_engine_settings"):
        assert hasattr(core, name), name


if __name__ == "__main__":
    sys.exit(__import__("pytest").main([__file__, "-q"]))
