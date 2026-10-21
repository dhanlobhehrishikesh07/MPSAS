"""
tests/test_6d5_fixes.py
───────────────────────
Task 6D-5: the three defects the owner's Windows run found (2026-10-20/21).

D1  Closing the Firebase listeners blocked for 9 to 60 s BEFORE the drain clock
    started, so a 60 s drain took 121 s and the SCL guard cut the drain early.
    Now the listeners close on their own thread beside the drain.
D2  The Start button (and --auto-start) ran the whole start, including the
    minutes-long bandwidth check, on the window thread: "Not Responding".
    Now it runs on its own thread and the window shows STARTING.
D3  The status line said "0 file(s) left" while the doors were closing, and the
    Force stop button was cut off by the window edge.

Run with pytest (Tk tests need xvfb-run -a on Linux), or: python tests/test_6d5_fixes.py
"""
import os
import sys
import threading
import time
import types

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest                                                    # noqa: E402

import threads                                                   # noqa: E402
import gui_stop_controller as gsc                                # noqa: E402
from gui_stop_controller import StopController                   # noqa: E402
from sync_engine import engine_settings, infra_stream, state as st   # noqa: E402
from sync_engine import stop_status                              # noqa: E402
from test_engine_lifecycle import REAL_CORE                      # noqa: E402
from test_stop_closer import ProgressCore                        # noqa: E402
from test_gui_stop_controller import FakeTM, MemSettings         # noqa: E402


@pytest.fixture(autouse=True)
def _paths(tmp_path, monkeypatch):
    monkeypatch.setattr(stop_status, "STATUS_PATH", tmp_path / "stop_status.json")
    monkeypatch.setattr(stop_status, "FORCE_FLAG_PATH", tmp_path / "force_stop.flag")
    monkeypatch.setattr(engine_settings, "SETTINGS_PATH", tmp_path / "engine_settings.json")
    stop_status._last_write[0] = 0.0
    yield
    threads.core = REAL_CORE


def _wait(cond, timeout=5.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.01)
    return cond()


# ═════════════════════════ D1: listener close beside the drain ══════════════════
class SlowCloseCore(ProgressCore):
    """close_listeners blocks until released, like Firebase's listener.close()."""

    def __init__(self):
        super().__init__()
        self.close_release = threading.Event()
        self.close_started = threading.Event()
        self.drain_started_at = None
        self.close_started_at = None
        self.close_fail = False

    def close_listeners(self):
        self.close_started_at = time.monotonic()
        self.close_started.set()
        self._rec("close_listeners")
        self.close_release.wait(30)
        if self.close_fail:
            raise RuntimeError("listener.close() blew up")
        self._rec("close_listeners_done")

    def flush_dirty_checkpoints(self):
        self._rec("flush_checkpoints")

    def drain_top_level(self, deadline, stall, force_event=None, poll=0.02, progress=None):
        self.drain_started_at = time.monotonic()
        return super().drain_top_level(deadline, stall, force_event, poll, progress)


def _tm(fake):
    threads.core = fake
    tm = threads.ServerThreadManager()
    tm.full_start("S")
    return tm


def test_d1_the_drain_starts_while_the_listeners_are_still_closing():
    fake = SlowCloseCore()                       # close blocks; drain_gate None: drain ends at once
    tm = _tm(fake)
    t0 = time.monotonic()
    h = tm.begin_stop()
    assert fake.close_started.wait(2), "the listener close must start"
    assert _wait(lambda: fake.drain_started_at is not None, 2), "drain must not wait for the close"
    assert fake.drain_started_at - t0 < 1.0, "the drain clock started more than 1 s after Stop was pressed"
    assert not h.done.is_set(), "the stop must still wait (a bounded time) for the close at the end"
    fake.close_release.set()
    assert h.done.wait(5) and tm.state == threads.STOPPED
    assert fake.calls.index("close_listeners_done") < fake.calls.index("flush_checkpoints")
    assert tm.last_stop_report["streams_closed"].startswith("closed in ")


def test_d1_total_stop_time_is_the_longer_of_the_two_not_the_sum():
    fake = SlowCloseCore(); fake.drain_gate = threading.Event()   # drain runs until released
    tm = _tm(fake)
    t0 = time.monotonic()
    h = tm.begin_stop()
    assert _wait(lambda: fake.drain_started_at is not None, 2)
    time.sleep(0.5)                                  # the close "takes" 0.5 s of the drain
    fake.close_release.set()
    time.sleep(0.5)                                  # drain goes on 0.5 s more
    fake.drain_gate.set()
    assert h.done.wait(5)
    took = time.monotonic() - t0
    assert took < 1.8, f"stop took {took:.2f}s; close and drain must overlap (sum would be about 2.0s)"


def test_d1_a_stuck_close_does_not_hold_the_stop_forever():
    fake = SlowCloseCore()                           # never released inside the test
    tm = _tm(fake)
    tm.STREAM_CLOSE_JOIN_S = 0.4
    t0 = time.monotonic()
    rep = tm.stop()
    assert time.monotonic() - t0 < 3.0
    assert tm.state == threads.STOPPED
    assert rep["streams_closed"] == "still closing"
    assert "flush_checkpoints" in fake.calls, "checkpoints are still flushed"
    fake.close_release.set()


def test_d1_a_failing_close_is_logged_and_the_stop_finishes():
    fake = SlowCloseCore(); fake.close_fail = True
    tm = _tm(fake)
    fake.close_release.set()
    rep = tm.stop()
    assert tm.state == threads.STOPPED and "flush_checkpoints" in fake.calls
    assert rep["streams_closed"].startswith("closed in ")


def test_d1_force_stop_is_honoured_while_the_listeners_are_still_closing():
    fake = SlowCloseCore(); fake.drain_gate = threading.Event()
    tm = _tm(fake)
    h = tm.begin_stop()
    assert _wait(lambda: fake.drain_started_at is not None, 2)
    assert tm.request_force_stop()
    assert _wait(lambda: fake.force_seen.is_set(), 2), "Force stop must reach the drain at once, not after the close"
    fake.close_release.set()
    assert h.done.wait(5)


class _FakeListener:
    def __init__(self, log, delay=0.0):
        self.log, self.delay = log, delay

    def close(self):
        time.sleep(self.delay); self.log.append("closed")


def test_d1_infra_stream_close_listeners_empties_the_shared_list_in_place():
    shared = infra_stream._active_listeners
    log = []
    shared[:] = [_FakeListener(log), _FakeListener(log)]
    infra_stream.close_listeners()
    assert log == ["closed", "closed"]
    assert infra_stream._active_listeners is shared and shared == [], "same list object, emptied in place"


def test_d1_infra_stream_flush_does_not_touch_listeners_and_stop_all_does_both(monkeypatch):
    shared = infra_stream._active_listeners
    log = []
    flushed = []
    shared[:] = [_FakeListener(log)]
    monkeypatch.setattr(infra_stream, "_flush_checkpoint", lambda p: flushed.append(p))
    monkeypatch.setitem(infra_stream._checkpoint_dirty, "P", True)
    infra_stream.flush_dirty_checkpoints()
    assert flushed == ["P"] and log == [] and len(shared) == 1
    flushed.clear()
    infra_stream.stop_all_streams()
    assert flushed == ["P"] and log == ["closed"] and shared == []
    infra_stream._checkpoint_dirty.pop("P", None)


# ═════════════════════════ D2: Start on its own thread ═══════════════════════════
class StartTM(FakeTM):
    """FakeTM with a slow full_start that sets STARTING first, like the real one."""

    def __init__(self, delay=0.6, fail=None):
        super().__init__("STOPPED")
        self.delay, self.fail = delay, fail
        self.full_start_calls = []
        self.release = threading.Event()

    def full_start(self, name):
        self.full_start_calls.append(name)
        self.state = "STARTING"
        self.release.wait(self.delay)
        if self.fail:
            self.state = "STOPPED"
            raise RuntimeError(self.fail)
        self.state = "RUNNING"


def test_d2_click_start_returns_at_once_and_view_says_starting():
    tm = StartTM(delay=5.0)
    c = StopController(tm, MemSettings())
    t0 = time.monotonic()
    h = c.click_start("S")
    assert time.monotonic() - t0 < 0.3, "the Start click must not wait for the start"
    assert h is not None and not h.done.is_set()
    assert _wait(lambda: tm.state == "STARTING")
    v = c.view("S")
    assert v["mode"] == "starting" and "STARTING" in v["text"] and v["color"] == "yellow"
    assert not v["start_enabled"] and not v["stop_enabled"] and not v["force_visible"] and not v["running"]
    assert c.starting and not c.closing
    tm.release.set()
    assert h.done.wait(3)
    assert c.view("S")["mode"] == "online"


def test_d2_a_second_click_while_starting_joins_the_first_start():
    tm = StartTM(delay=5.0)
    c = StopController(tm, MemSettings())
    h1 = c.click_start("S"); h2 = c.click_start("S")
    assert h2 is h1
    tm.release.set(); h1.done.wait(3)
    assert tm.full_start_calls == ["S"], "one start only"


def test_d2_start_finished_is_handed_out_once():
    tm = StartTM(delay=0.0)
    c = StopController(tm, MemSettings())
    h = c.click_start("S"); assert h.done.wait(3)
    assert c.take_start_finished() is h and c.take_start_finished() is None


def test_d2_a_failed_start_is_reported_and_the_window_goes_back_to_offline():
    tm = StartTM(delay=0.0, fail="no network")
    c = StopController(tm, MemSettings())
    h = c.click_start("S"); assert h.done.wait(3)
    assert h.error == "no network"
    assert c.take_start_finished().error == "no network"
    v = c.view("S")
    assert v["mode"] == "offline" and v["start_enabled"]


def test_d2_no_start_when_already_running_or_closing():
    c = StopController(StartTM(), MemSettings()); c.tm.state = "RUNNING"
    assert c.click_start("S") is None
    c2 = StopController(StartTM(), MemSettings()); c2.tm.state = "DRAINING"
    assert c2.click_start("S") is None and not c2.tm.full_start_calls


def test_d2_a_start_begun_elsewhere_also_shows_starting():
    tm = FakeTM("STARTING")                        # a remote Command Centre start
    c = StopController(tm, MemSettings())
    v = c.view("S")
    assert v["mode"] == "starting" and not v["start_enabled"] and not v["stop_enabled"]


def test_d2_closing_wins_over_starting_in_the_view():
    tm = FakeTM("DRAINING"); tm.board = {"phase": "draining", "files_left": 2, "elapsed_s": 3}
    c = StopController(tm, MemSettings())
    c._start_handle = gsc.StartHandle()            # a start that has not finished
    assert c.view("S")["mode"] == "closing"


def test_d2_with_the_real_manager_the_start_runs_off_the_calling_thread():
    fake = SlowStartCore()
    threads.core = fake
    mgr = threads.ServerThreadManager()
    c = StopController(mgr, MemSettings())
    caller = threading.current_thread()
    t0 = time.monotonic()
    h = c.click_start("S")
    assert time.monotonic() - t0 < 0.3
    assert _wait(lambda: mgr.state == threads.STARTING, 2)
    assert c.view("S")["mode"] == "starting"
    fake.release.set()
    assert h.done.wait(5) and mgr.state == threads.RUNNING
    assert fake.start_thread is not caller
    mgr.stop()


class SlowStartCore(ProgressCore):
    def __init__(self):
        super().__init__()
        self.release = threading.Event(); self.start_thread = None

    def start_monitor(self, k):                    # where the real calibration runs
        self.start_thread = threading.current_thread()
        self._rec("start_monitor")
        self.release.wait(10)


# ═════════════════════════ D3: wording ═══════════════════════════════════════════
@pytest.mark.parametrize("phase", ["", "intake_closed"])
def test_d3_no_zero_files_left_before_the_drain_has_counted(phase):
    tm = FakeTM("DRAINING"); tm.board = {"phase": phase, "files_left": 0, "elapsed_s": 5}
    v = StopController(tm, MemSettings()).view("S")
    assert "0 file(s) left" not in v["text"] and "closing the doors" in v["text"]


def test_d3_files_left_is_shown_once_the_drain_runs():
    tm = FakeTM("DRAINING"); tm.board = {"phase": "draining", "files_left": 1, "elapsed_s": 9}
    assert "1 file(s) left" in StopController(tm, MemSettings()).view("S")["text"]


# ═════════════════════════ real window (needs tkinter + display) ═════════════════
@pytest.fixture
def win(monkeypatch, tmp_path):
    try:
        import tkinter
        import gui
    except Exception as e:
        pytest.skip(f"GUI cannot be imported here: {e}")
    fake = SlowStartCore()
    threads.core = fake
    mgr = threads.ServerThreadManager()
    monkeypatch.setattr(gui.tm, "thread_manager", mgr)
    monkeypatch.setattr(gui.core, "init_firebase", lambda: False)
    monkeypatch.setattr(gui.messagebox, "askyesno", lambda *a, **k: True)
    monkeypatch.setattr(gui.messagebox, "showerror", lambda *a, **k: None)
    try:
        app = gui.App()
    except tkinter.TclError as e:
        threads.core = REAL_CORE
        pytest.skip(f"no display: {e}")
    w = types.SimpleNamespace(app=app, mgr=mgr, fake=fake, tk=tkinter, gui=gui)
    yield w
    fake.release.set()
    if fake.drain_gate is not None:
        fake.drain_gate.set()
    mgr.stop()
    try:
        app.destroy()
    except Exception:
        pass
    threads.core = REAL_CORE


def _pump(w, seconds=0.0, until=None, timeout=8.0):
    end = time.monotonic() + (timeout if until else seconds)
    while time.monotonic() < end:
        try:
            w.app.update()
        except w.tk.TclError:
            return until() if until else True
        if until and until():
            return True
        time.sleep(0.02)
    return until() if until else True


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
def test_d2_real_window_stays_alive_while_the_start_runs_and_shows_starting(win):
    ticks = []
    def tick():
        ticks.append(1); win.app.after(30, tick)
    win.app.after(30, tick)
    t0 = time.monotonic()
    win.app._start()
    assert time.monotonic() - t0 < 0.5, "the Start click must not run the start on the window thread"
    assert _pump(win, until=lambda: "STARTING" in win.app._lbl_srv.cget("text"))
    n0 = len(ticks); _pump(win, 0.6)
    assert len(ticks) - n0 >= 8, "the window's event loop must stay alive during the start"
    assert str(win.app._btn_start.cget("state")) == "disabled" and str(win.app._btn_stop.cget("state")) == "disabled"
    win.fake.release.set()
    assert _pump(win, until=lambda: "ONLINE" in win.app._lbl_srv.cget("text"))
    assert str(win.app._btn_stop.cget("state")) == "normal"


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
def test_d3_real_window_force_stop_button_fits_inside_the_window(win):
    win.app.geometry("1100x860"); _pump(win, 0.3)    # narrower than the owner's 1536 px window
    win.fake.release.set()
    win.mgr.full_start("S")
    win.fake.drain_gate = threading.Event()
    win.mgr.begin_stop()
    assert _pump(win, until=lambda: win.app._force_shown, timeout=5)
    _pump(win, 0.3)
    b = win.app._btn_force
    right_edge = b.winfo_rootx() + b.winfo_width() - win.app.winfo_rootx()
    assert b.winfo_ismapped() and b.winfo_width() >= b.winfo_reqwidth() \
        and right_edge <= win.app.winfo_width() - 8, \
        f"Force stop button is cut off: its right edge {right_edge}px, window {win.app.winfo_width()}px"
    win.fake.drain_gate.set()


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
