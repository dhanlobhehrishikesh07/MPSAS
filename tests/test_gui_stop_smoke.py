"""
tests/test_gui_stop_smoke.py
────────────────────────────
Task 6D-3: the real window (gui.App) driven against a real
ServerThreadManager whose drain is a slow fake. Proves, on a real Tk loop,
that Stop returns at once, the window keeps running during the drain and
shows CLOSING (not OFFLINE), Force stop ends it, closing the window waits for
the stop, and the drain selector saves the one wall rule.

Needs tkinter, a display (on Linux: xvfb-run -a python -m pytest ...) and the
GUI's own imports (firebase_admin, psutil, ...). Without them every test here
is skipped, not failed. On the Windows machine it runs for real.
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
from sync_engine import engine_settings                          # noqa: E402
from test_engine_lifecycle import REAL_CORE                      # noqa: E402
from test_stop_closer import ProgressCore                        # noqa: E402


# gui.py's background threads (_bg_firebase_init, the Firebase worker) call
# self.after() from another thread. That is fine inside a real mainloop(); here
# the test pumps update() by hand, so Tk complains once per call. Existing
# behavior, not something these tests check, so the warning is silenced.
pytestmark = pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")


@pytest.fixture
def env(monkeypatch, tmp_path):
    try:
        import tkinter
        import gui
    except Exception as e:                                       # no tkinter / no deps
        pytest.skip(f"GUI cannot be imported here: {e}")
    fake = ProgressCore(); fake.drain_gate = threading.Event()
    threads.core = fake
    mgr = threads.ServerThreadManager()
    monkeypatch.setattr(gui.tm, "thread_manager", mgr)
    monkeypatch.setattr(gui.core, "init_firebase", lambda: False)
    monkeypatch.setattr(engine_settings, "SETTINGS_PATH", tmp_path / "engine_settings.json")
    monkeypatch.setattr(gui.messagebox, "askyesno", lambda *a, **k: True)
    try:
        app = gui.App()
    except tkinter.TclError as e:                                # no display
        threads.core = REAL_CORE
        pytest.skip(f"no display: {e}")
    e = types.SimpleNamespace(app=app, mgr=mgr, fake=fake, gui=gui, tk=tkinter)
    yield e
    fake.drain_gate.set()
    h = mgr._closer                      # let a running closer finish while the
    if h is not None:                    # status-file path is still redirected
        h.done.wait(5)
    try:
        app.destroy()
    except Exception:
        pass
    threads.core = REAL_CORE


def alive(e):
    try:
        return bool(e.app.winfo_exists())
    except e.tk.TclError:
        return False


def pump(e, seconds=0.0, until=None, timeout=8.0):
    """Run the Tk loop. Returns True when `until` became true (or after
    `seconds` when there is no condition)."""
    end = time.monotonic() + (timeout if until else seconds)
    while time.monotonic() < end:
        try:
            e.app.update()
        except e.tk.TclError:
            return until() if until else True
        if until and until():
            return True
        time.sleep(0.02)
    return until() if until else True


def label(e):   return e.app._lbl_srv.cget("text")
def state(w):   return str(w.cget("state"))


def start_engine(e):
    e.mgr.full_start("S")
    e.app._poll_status()
    pump(e, 0.05)


def test_window_starts_offline(env):
    pump(env, 0.1)
    assert "OFFLINE" in label(env)
    assert state(env.app._btn_start) == "normal" and state(env.app._btn_stop) == "disabled"
    assert env.app._force_shown is False


def test_running_engine_shows_online_and_enables_stop(env):
    start_engine(env)
    assert "ONLINE" in label(env) and state(env.app._btn_stop) == "normal" and state(env.app._btn_start) == "disabled"


def test_stop_returns_at_once_and_the_window_keeps_running_and_shows_closing(env):
    start_engine(env)
    ticks = []
    def tick():
        ticks.append(1)
        env.app.after(30, tick)
    env.app.after(30, tick)
    t0 = time.monotonic()
    env.app._stop()
    assert time.monotonic() - t0 < 0.5, "the Stop click must not wait for the drain"
    assert pump(env, until=lambda: "CLOSING" in label(env) and "1 file(s) left" in label(env))
    n0 = len(ticks); pump(env, 0.6)
    assert len(ticks) - n0 >= 8, "the window's event loop must stay alive during the drain"
    assert "OFFLINE" not in label(env)
    assert state(env.app._btn_start) == "disabled" and state(env.app._btn_stop) == "disabled"
    assert env.app._force_shown is True and state(env.app._btn_force) == "normal"
    env.fake.drain_gate.set()
    assert pump(env, until=lambda: "OFFLINE" in label(env))
    assert state(env.app._btn_start) == "normal" and env.app._force_shown is False


def test_force_stop_button_ends_a_long_drain(env):
    start_engine(env)
    env.app._stop()
    assert pump(env, until=lambda: env.app._force_shown and "CLOSING" in label(env))
    env.app._on_force_click()
    assert pump(env, until=lambda: "OFFLINE" in label(env))
    assert env.mgr.last_stop_report["drain"]["result"] == "forced"


def test_closing_started_remotely_shows_as_closing_in_the_window(env):
    start_engine(env)
    env.mgr.begin_stop()                              # what a remote shutdown does
    pump(env, until=lambda: env.mgr.state == "DRAINING")
    env.app._poll_status()
    assert "CLOSING" in label(env) and "OFFLINE" not in label(env)
    assert state(env.app._btn_start) == "disabled"
    env.fake.drain_gate.set()
    assert pump(env, until=lambda: "OFFLINE" in label(env))


def test_start_is_ignored_while_the_engine_is_closing(env):
    start_engine(env)
    env.app._stop()
    pump(env, until=lambda: env.mgr.state == "DRAINING")
    env.app._start()
    assert env.mgr.state == "DRAINING" and env.fake.calls.count("register_server") == 1


def test_closing_the_window_waits_for_the_drain_then_exits(env):
    start_engine(env)
    env.app._on_close()
    assert pump(env, until=lambda: env.mgr.state == "DRAINING")
    pump(env, 0.6)
    assert alive(env), "the window must not exit in the middle of a drain"
    assert "CLOSING" in label(env)
    env.fake.drain_gate.set()
    assert pump(env, until=lambda: not alive(env)), "it exits once the stop has finished"
    assert env.mgr.state == "STOPPED"


def test_pressing_close_twice_during_the_drain_offers_force_stop(env):
    start_engine(env)
    env.app._on_close()
    pump(env, until=lambda: env.mgr.state == "DRAINING")
    env.app._on_close()                               # askyesno is patched to True: Force and exit
    assert pump(env, until=lambda: not alive(env))
    assert env.mgr.last_stop_report["drain"]["result"] == "forced"


def test_closing_a_stopped_window_exits_at_once(env):
    pump(env, 0.1)
    env.app._on_close()
    assert not alive(env)


def test_drain_selector_saves_the_one_saved_rule(env):
    app = env.app
    assert app._cb_drain.get() == "30 seconds"
    app._cb_drain.set("60 seconds"); app._on_drain_chosen()
    assert engine_settings.load()["drain_deadline_s"] == 60.0
    app._cb_drain.set("Until done"); app._on_drain_chosen()
    assert engine_settings.load()["drain_mode"] == "until_done" and app._cb_drain.get() == "Until done"


def test_custom_drain_asks_for_a_number_and_shows_it(env, monkeypatch):
    monkeypatch.setattr(env.gui.simpledialog, "askfloat", lambda *a, **k: 45.0)
    env.app._cb_drain.set("Custom..."); env.app._on_drain_chosen()
    assert engine_settings.load()["drain_deadline_s"] == 45.0
    assert env.app._cb_drain.get() == "45 seconds (custom)"
    monkeypatch.setattr(env.gui.simpledialog, "askfloat", lambda *a, **k: None)   # user cancels
    env.app._cb_drain.set("Custom..."); env.app._on_drain_chosen()
    assert engine_settings.load()["drain_deadline_s"] == 45.0 and env.app._cb_drain.get() == "45 seconds (custom)"


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
