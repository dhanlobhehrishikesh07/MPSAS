"""
tests/test_gui_stop_controller.py
─────────────────────────────────
Task 6D-3: the logic behind the GUI's Stop, Force stop, drain selector and
window close (gui_stop_controller.py). No screen needed.

Run with pytest, or:  python tests/test_gui_stop_controller.py
"""
import math
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest                                                    # noqa: E402

import threads                                                   # noqa: E402
import gui_stop_controller as gsc                                # noqa: E402
from gui_stop_controller import StopController                   # noqa: E402
from sync_engine import engine_settings                          # noqa: E402
from test_engine_lifecycle import REAL_CORE                      # noqa: E402
from test_stop_closer import ProgressCore                        # noqa: E402


class FakeHandle:
    def __init__(self):
        self.done = threading.Event(); self.report = None; self.error = None; self.requests = 1


class FakeTM:
    def __init__(self, state="STOPPED"):
        self.state = state
        self.board = {}
        self.begin_calls = 0
        self.handle = None
        self.force_calls = 0

    def stop_status(self):        return dict(self.board)

    def begin_stop(self):
        self.begin_calls += 1
        if self.handle is None or self.handle.done.is_set():
            self.handle = FakeHandle()
        return self.handle

    def request_force_stop(self):
        self.force_calls += 1; return True


class MemSettings:
    def __init__(self, **kw):
        self.data = {"drain_mode": "seconds", "drain_deadline_s": 30, "stall_guard_s": 120,
                     "catch_up_scan": "since_last_run"}
        self.data.update(kw)

    def load(self):        return dict(self.data)
    def save(self, s):     self.data = dict(s)


# ── the status line and buttons ─────────────────────────────────────────────

def test_state_names_match_the_thread_manager():
    assert (gsc.STOPPED, gsc.STARTING, gsc.RUNNING, gsc.DRAINING) == \
           (threads.STOPPED, threads.STARTING, threads.RUNNING, threads.DRAINING)


def test_offline_view():
    v = StopController(FakeTM("STOPPED"), MemSettings()).view("S")
    assert v["mode"] == "offline" and "OFFLINE" in v["text"] and v["color"] == "red"
    assert v["start_enabled"] and not v["stop_enabled"] and not v["force_visible"] and not v["running"]


@pytest.mark.parametrize("state", ["RUNNING"])      # STARTING has its own view since task 6D-5
def test_online_view(state):
    v = StopController(FakeTM(state), MemSettings()).view("S")
    assert v["mode"] == "online" and "ONLINE" in v["text"] and "S" in v["text"] and v["color"] == "green"
    assert v["stop_enabled"] and not v["start_enabled"] and not v["force_visible"] and v["running"]


def test_draining_shows_closing_never_offline_and_blocks_start_and_stop():
    tm = FakeTM("DRAINING"); tm.board = {"phase": "draining", "files_left": 4, "elapsed_s": 12.4}
    v = StopController(tm, MemSettings()).view("S")
    assert v["mode"] == "closing" and "CLOSING" in v["text"] and "OFFLINE" not in v["text"]
    assert "4 file(s) left" in v["text"] and "12s" in v["text"] and v["color"] == "yellow"
    assert not v["start_enabled"] and not v["stop_enabled"] and v["force_visible"] and v["force_enabled"]
    assert v["running"] is False


@pytest.mark.parametrize("phase,words", [("hard_stage", "stopping the rest"), ("closing_pools", "closing pools"),
                                         ("saving", "saving the pending list"), ("monitor_stop", "final steps")])
def test_later_phases_are_named_in_plain_words(phase, words):
    tm = FakeTM("DRAINING"); tm.board = {"phase": phase, "files_left": 0, "elapsed_s": 31}
    assert words in StopController(tm, MemSettings()).view("S")["text"]


def test_closing_is_shown_from_the_moment_the_closer_starts():
    tm = FakeTM("RUNNING"); c = StopController(tm, MemSettings())
    c.click_stop()                                   # the closer thread has not taken the lock yet
    v = c.view("S")
    assert v["mode"] == "closing" and "starting to close" in v["text"] and not v["stop_enabled"]


def test_after_the_stop_the_view_is_offline_again():
    tm = FakeTM("RUNNING"); c = StopController(tm, MemSettings())
    h = c.click_stop(); tm.state = "STOPPED"; h.done.set()
    assert c.view("S")["mode"] == "offline"


# ── actions ─────────────────────────────────────────────────────────────────

def test_click_stop_does_nothing_when_stopped():
    tm = FakeTM("STOPPED"); c = StopController(tm, MemSettings())
    assert c.click_stop() is None and tm.begin_calls == 0


def test_click_stop_hands_over_and_a_second_click_joins():
    tm = FakeTM("RUNNING"); c = StopController(tm, MemSettings())
    h1 = c.click_stop(); h2 = c.click_stop()
    assert h1 is h2 and tm.begin_calls == 2 and c.closing


def test_force_only_while_closing_and_button_says_forcing_after():
    tm = FakeTM("RUNNING"); c = StopController(tm, MemSettings())
    assert c.click_force() is False and tm.force_calls == 0
    c.click_stop(); tm.state = "DRAINING"
    assert c.click_force() is True and tm.force_calls == 1
    v = c.view("S")
    assert "Forcing" in v["force_text"] and v["force_enabled"] is False
    tm.handle.done.set(); tm.state = "STOPPED"
    assert c.view("S")["mode"] == "offline"
    tm.state = "DRAINING"; assert c.view("S")["force_enabled"] is True, "a new closing starts fresh"


def test_take_finished_hands_the_handle_out_once():
    tm = FakeTM("RUNNING"); c = StopController(tm, MemSettings())
    h = c.click_stop()
    assert c.take_finished() is None
    h.done.set()
    assert c.take_finished() is h and c.take_finished() is None


# ── closing the window ──────────────────────────────────────────────────────

def test_close_when_stopped_exits_at_once():
    c = StopController(FakeTM("STOPPED"), MemSettings())
    assert c.close_action() == "exit"


def test_close_when_running_asks_then_waits_for_the_stop_and_exits_only_after():
    tm = FakeTM("RUNNING"); c = StopController(tm, MemSettings())
    assert c.close_action() == "confirm"
    h = c.begin_close()
    assert h is not None and tm.begin_calls == 1 and c.close_requested
    tm.state = "DRAINING"
    assert c.exit_ready() is False, "never exit in the middle of a drain"
    assert c.close_action() == "wait_again"
    h.done.set(); tm.state = "STOPPED"
    assert c.exit_ready() is True


def test_close_while_a_remote_stop_is_closing_joins_it_without_asking():
    tm = FakeTM("DRAINING"); c = StopController(tm, MemSettings())
    assert c.close_action() == "wait"
    c.begin_close()
    assert c.close_requested and tm.begin_calls == 1
    tm.state = "STOPPED"; tm.handle.done.set()
    assert c.exit_ready()


def test_close_request_on_a_stopped_engine_starts_nothing():
    tm = FakeTM("STOPPED"); c = StopController(tm, MemSettings())
    assert c.begin_close() is None and tm.begin_calls == 0 and c.exit_ready()


def test_a_failed_stop_does_not_trap_the_window():
    tm = FakeTM("RUNNING"); c = StopController(tm, MemSettings())
    h = c.begin_close(); h.error = "boom"; h.done.set(); tm.state = "STOPPED"
    assert c.exit_ready() is True


# ── the drain selector ──────────────────────────────────────────────────────

@pytest.mark.parametrize("data,label", [
    ({}, "30 seconds"), ({"drain_deadline_s": 60}, "60 seconds"),
    ({"drain_mode": "until_done"}, "Until done"),
    ({"drain_deadline_s": 45}, "45 seconds (custom)"), ({"drain_deadline_s": 12.5}, "12.5 seconds (custom)"),
])
def test_current_drain_label(data, label):
    assert StopController(FakeTM(), MemSettings(**data)).current_drain_label() == label


def test_drain_values_include_the_saved_custom_choice():
    vals = StopController(FakeTM(), MemSettings(drain_deadline_s=45)).drain_values()
    assert vals[0] == "45 seconds (custom)" and vals[-2:] == ["Until done", "Custom..."]
    assert StopController(FakeTM(), MemSettings()).drain_values() == ["30 seconds", "60 seconds", "Until done", "Custom..."]


def test_choosing_presets_saves_and_keeps_the_other_settings():
    st = MemSettings(); c = StopController(FakeTM(), st)
    assert c.choose_drain("60 seconds") == "saved"
    assert st.data["drain_mode"] == "seconds" and st.data["drain_deadline_s"] == 60.0
    assert st.data["stall_guard_s"] == 120 and st.data["catch_up_scan"] == "since_last_run"
    assert c.choose_drain("Until done") == "saved"
    assert st.data["drain_mode"] == "until_done" and st.data["drain_deadline_s"] == 60.0
    assert c.choose_drain("30 seconds") == "saved" and st.data["drain_mode"] == "seconds"


def test_custom_needs_a_number_and_an_existing_custom_entry_changes_nothing():
    st = MemSettings(); c = StopController(FakeTM(), st)
    before = dict(st.data)
    assert c.choose_drain("Custom...") == "custom_needed" and st.data == before
    assert c.choose_drain("45 seconds (custom)") == "unchanged" and st.data == before


def test_set_drain_seconds_accepts_good_numbers():
    st = MemSettings(drain_mode="until_done"); c = StopController(FakeTM(), st)
    assert c.set_drain_seconds("45") == 45.0
    assert st.data["drain_mode"] == "seconds" and st.data["drain_deadline_s"] == 45.0


@pytest.mark.parametrize("bad", ["abc", "", None, 0, -5, math.nan, math.inf, 86401, [1]])
def test_set_drain_seconds_rejects_nonsense_and_saves_nothing(bad):
    st = MemSettings(); c = StopController(FakeTM(), st); before = dict(st.data)
    with pytest.raises(ValueError):
        c.set_drain_seconds(bad)
    assert st.data == before


def test_gui_choice_reaches_the_engine_and_the_guard(tmp_path, monkeypatch):
    """One wall rule: what the GUI saves is what the engine loads and what the
    SCL guard reads."""
    f = tmp_path / "engine_settings.json"
    monkeypatch.setattr(engine_settings, "SETTINGS_PATH", f)
    from scl_handlers import _drain_wait
    c = StopController(FakeTM(), engine_settings)
    c.choose_drain("60 seconds")
    assert engine_settings.load()["drain_deadline_s"] == 60.0
    assert _drain_wait.read_drain_setting(f) == ("seconds", 60.0)
    assert _drain_wait.wait_limit_s(_drain_wait.read_drain_setting(f)) == 75.0
    c.choose_drain("Until done")
    assert engine_settings.load()["drain_mode"] == "until_done"
    assert _drain_wait.read_drain_setting(f) == ("until_done", None)


# ── with the real thread manager ────────────────────────────────────────────

def test_controller_with_the_real_manager_never_blocks_and_ends_offline():
    fake = ProgressCore(); fake.drain_gate = threading.Event()
    threads.core = fake
    try:
        tm = threads.ServerThreadManager(); tm.full_start("S")
        c = StopController(tm, MemSettings())
        assert c.view("S")["mode"] == "online"
        t0 = time.monotonic(); h = c.click_stop()
        assert time.monotonic() - t0 < 0.5
        end = time.monotonic() + 5
        while time.monotonic() < end and not (c.view("S")["mode"] == "closing" and c.view("S")["files_left"] == 1):
            time.sleep(0.02)
        v = c.view("S")
        assert v["mode"] == "closing" and v["files_left"] == 1 and "OFFLINE" not in v["text"]
        assert c.click_force() is True
        assert h.done.wait(5) and h.report["drain"]["result"] == "forced"
        assert c.view("S")["mode"] == "offline" and c.take_finished() is h
    finally:
        threads.core = REAL_CORE


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
