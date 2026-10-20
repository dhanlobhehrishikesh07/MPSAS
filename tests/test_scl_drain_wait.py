"""
tests/test_scl_drain_wait.py
────────────────────────────
Task 6D-2: how the SCL guard waits for Layer 3's drain
(scl_handlers/_drain_wait.py) and how force_shutdown / force_restart_server
use it. A fake clock stands in for time, so a 10-minute cap runs instantly.

Run with pytest, or:  python tests/test_scl_drain_wait.py
"""
import json
import os
import sys
import types

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

for name in ("firebase_admin", "psutil"):          # the sandbox may lack them
    try:
        __import__(name)
    except ImportError:
        m = types.ModuleType(name)
        if name == "firebase_admin":
            m.db = types.SimpleNamespace(reference=lambda path: None)
        else:
            m.pid_exists = lambda pid: False
            m.Process = lambda pid: None
        sys.modules[name] = m

import pytest                                                    # noqa: E402

from scl_handlers import _drain_wait as dw                       # noqa: E402
from scl_handlers import _icl_bridge, force_shutdown, force_restart_server  # noqa: E402
from sync_engine import engine_settings, stop_status            # noqa: E402

BASE_WALL = 1_000_000.0


class FakeTime:
    def __init__(self):
        self.t = 0.0

    def clock(self):        return self.t
    def wall(self):         return BASE_WALL + self.t
    def sleep(self, s):     self.t += s


def run(setting, node_at, status_at=None, **kw):
    """Drive stop_layer3 with scripted answers. node_at(t) -> Firebase node;
    status_at(t, wall) -> stop_status.json content (or None)."""
    ft = FakeTime(); flags = []
    out = dw.stop_layer3(
        "dev1", sender=lambda: "REF", poller=lambda ref: node_at(ft.t),
        status_reader=(lambda: status_at(ft.t, ft.wall())) if status_at else (lambda: None),
        flag_writer=lambda: flags.append(ft.t) or True, setting=setting,
        clock=ft.clock, wall=ft.wall, sleep=ft.sleep, **kw)
    return out, flags, ft


# ── the one wall rule ───────────────────────────────────────────────────────

@pytest.mark.parametrize("content,expected", [
    (None, ("seconds", 30.0)),
    ('{"drain_deadline_s": 60}', ("seconds", 60.0)),
    ('{"drain_mode": "until_done"}', ("until_done", None)),
    ('{"drain_mode": "until_done", "drain_deadline_s": 5}', ("until_done", None)),
    ('{"drain_deadline_s": 0}', ("seconds", 30.0)),
    ('{"drain_deadline_s": true}', ("seconds", 30.0)),
    ('{"drain_mode": "banana"}', ("seconds", 30.0)),
    ('not json', ("seconds", 30.0)),
    ('[1, 2]', ("seconds", 30.0)),
])
def test_guard_reads_the_same_rule_as_the_engine(tmp_path, monkeypatch, content, expected):
    f = tmp_path / "engine_settings.json"
    if content is not None:
        f.write_text(content, encoding="utf-8")
    monkeypatch.setattr(engine_settings, "SETTINGS_PATH", f)
    eng = engine_settings.load()
    eng_pair = ("until_done", None) if eng["drain_mode"] == "until_done" else ("seconds", float(eng["drain_deadline_s"]))
    assert dw.read_drain_setting(f) == expected == eng_pair, "guard and engine must never disagree"


def test_guard_and_engine_use_the_same_files():
    # the engine's default folder is the one above sync_engine/ (conftest
    # redirects stop_status's own paths during tests, so compute it from the file)
    folder = os.path.dirname(os.path.dirname(os.path.abspath(stop_status.__file__)))
    assert str(dw.STATUS_PATH) == os.path.join(folder, "stop_status.json")
    assert str(dw.FORCE_FLAG_PATH) == os.path.join(folder, "force_stop.flag")
    assert dw.SETTINGS_PATH == engine_settings.SETTINGS_PATH


def test_wait_limit_follows_the_saved_rule():
    assert dw.wait_limit_s(("seconds", 30.0)) == 45.0
    assert dw.wait_limit_s(("seconds", 60.0)) == 75.0
    assert dw.wait_limit_s(("until_done", None)) == 600.0


# ── waiting ─────────────────────────────────────────────────────────────────

def test_a_25_second_drain_is_not_cut_though_the_old_wait_was_15_seconds():
    node = lambda t: ({"status": "pending"} if t < 1 else
                      {"status": "in_progress"} if t < 25 else
                      {"status": "success", "result_msg": "Core engine stopped"})
    out, flags, ft = run(("seconds", 30.0), node)
    assert out["outcome"] == "stopped" and out["cut"] is False and out["status"] == "success"
    assert out["elapsed_s"] >= 24 and flags == []


def test_fixed_mode_cuts_only_after_deadline_plus_15_plus_force_wait():
    out, flags, ft = run(("seconds", 30.0), lambda t: {"status": "in_progress"},
                         status_at=lambda t, w: {"files_left": 3, "updated_at": w})
    assert out["outcome"] == "cut" and out["cut"] is True and out["status"] == "cut"
    assert out["files_left"] == 3 and "3 file" in out["summary"] and "CUT" in out["summary"]
    assert len(flags) == 1 and 45 <= flags[0] < 46, "the force flag goes out at drain time + 15 s"
    assert 65 <= out["elapsed_s"] < 67, "then 20 s more before the cut"


def test_force_flag_that_works_is_reported_as_forced_not_cut():
    node = lambda t: {"status": "in_progress"} if t < 50 else {"status": "success", "result_msg": "done"}
    out, flags, ft = run(("seconds", 30.0), node)
    assert out["outcome"] == "forced" and out["cut"] is False and out["status"] == "success"
    assert len(flags) == 1 and "Force stop" in out["summary"]


def test_no_listener_returns_after_10_seconds_without_a_flag():
    out, flags, ft = run(("seconds", 30.0), lambda t: {"status": "pending"})
    assert out["outcome"] == "no_listener" and out["status"] == "timeout"
    assert 10 <= out["elapsed_s"] < 11 and flags == []


def test_unreadable_node_is_treated_like_no_listener_not_a_crash():
    def boom(t): raise RuntimeError("offline")
    ft = FakeTime()
    out = dw.stop_layer3("d", sender=lambda: "R", poller=lambda r: boom(0), setting=("seconds", 30.0),
                         status_reader=lambda: None, flag_writer=lambda: True,
                         clock=ft.clock, wall=ft.wall, sleep=ft.sleep)
    assert out["outcome"] == "no_listener"


def test_failed_stop_is_reported_failed():
    node = lambda t: {"status": "in_progress"} if t < 3 else {"status": "failed", "result_msg": "boom"}
    out, flags, ft = run(("seconds", 30.0), node)
    assert out["outcome"] == "failed" and out["status"] == "failed" and "boom" in out["summary"]


def test_until_done_waits_while_progress_moves_up_to_the_10_minute_cap():
    fresh = lambda t, w: {"files_left": 2, "updated_at": w}          # engine keeps reporting
    out, flags, ft = run(("until_done", None), lambda t: {"status": "in_progress"}, status_at=fresh)
    assert len(flags) == 1 and 600 <= flags[0] < 601
    assert out["outcome"] == "cut" and 620 <= out["elapsed_s"] < 622


def test_until_done_gives_up_early_when_the_engine_stops_reporting():
    def stalled(t, w):
        return {"files_left": 2, "updated_at": BASE_WALL + min(t, 100)}   # last update at t=100
    out, flags, ft = run(("until_done", None), lambda t: {"status": "in_progress"}, status_at=stalled)
    assert len(flags) == 1 and 130 < flags[0] < 133, "30 s of silence is enough in until-done mode"
    assert out["outcome"] == "cut"


def test_a_status_file_left_by_an_old_stop_does_not_count_as_fresh_progress():
    old = lambda t, w: {"files_left": 9, "updated_at": BASE_WALL - 5000}
    out, flags, ft = run(("until_done", None), lambda t: {"status": "in_progress"}, status_at=old)
    assert out["outcome"] == "cut" and 600 <= flags[0] < 601, "an old file must not trigger an early cut"


def test_fixed_mode_ignores_the_status_file_staleness():
    out, flags, ft = run(("seconds", 30.0), lambda t: {"status": "in_progress"},
                         status_at=lambda t, w: {"files_left": 1, "updated_at": BASE_WALL})
    assert 45 <= flags[0] < 46


# ── the real flag file ──────────────────────────────────────────────────────

def test_write_force_flag_creates_the_file_the_engine_looks_for(tmp_path):
    f = tmp_path / "force_stop.flag"
    assert dw.write_force_flag(f) is True and f.exists()


def test_read_status_handles_missing_and_broken_files(tmp_path):
    assert dw.read_status(tmp_path / "none.json") is None
    (tmp_path / "bad.json").write_text("{x", encoding="utf-8")
    assert dw.read_status(tmp_path / "bad.json") is None
    (tmp_path / "ok.json").write_text(json.dumps({"files_left": 4}), encoding="utf-8")
    assert dw.read_status(tmp_path / "ok.json") == {"files_left": 4}


# ── the cascade handlers ────────────────────────────────────────────────────

class Recorder:
    def __init__(self, drain):
        self.calls = []; self.drain = drain

    def stop_layer3(self, device_name, **kw):
        self.calls.append("layer3"); return self.drain

    def l2(self, args, dev):
        self.calls.append("layer2"); return {"status": "success", "msg": "l2"}

    def l1(self, args, dev):
        self.calls.append("layer1"); return {"status": "success", "msg": "l1"}

    def start(self, args, dev):
        self.calls.append("start"); return {"status": "success", "msg": "up"}


CUT = {"outcome": "cut", "status": "cut", "cut": True, "files_left": 3, "elapsed_s": 66.0,
       "summary": "CUT at the limit after 66s with 3 file(s) left; they are recovered at the next start"}
OK = {"outcome": "stopped", "status": "success", "cut": False, "files_left": 0, "elapsed_s": 25.0,
      "summary": "stopped in 25s"}


def test_force_shutdown_waits_for_layer3_before_layer2_and_layer1(monkeypatch):
    r = Recorder(OK)
    monkeypatch.setattr(force_shutdown._drain_wait, "stop_layer3", r.stop_layer3)
    monkeypatch.setattr(force_shutdown.shutdown_server, "execute", r.l2)
    monkeypatch.setattr(force_shutdown.shutdown_layer1, "execute", r.l1)
    out = force_shutdown.execute({}, "dev1")
    assert r.calls == ["layer3", "layer2", "layer1"] and out["status"] == "success"
    assert "stopped in 25s" in out["msg"]


def test_force_shutdown_says_plainly_when_a_drain_was_cut(monkeypatch):
    r = Recorder(CUT)
    monkeypatch.setattr(force_shutdown._drain_wait, "stop_layer3", r.stop_layer3)
    monkeypatch.setattr(force_shutdown.shutdown_server, "execute", r.l2)
    monkeypatch.setattr(force_shutdown.shutdown_layer1, "execute", r.l1)
    out = force_shutdown.execute({}, "dev1")
    assert "CUT" in out["msg"] and "3 file(s) left" in out["msg"], "a cut must never be silent"
    assert r.calls == ["layer3", "layer2", "layer1"], "the cascade still completes after a cut"


def test_force_restart_stops_layer3_then_layer2_then_relaunches(monkeypatch):
    r = Recorder(OK)
    monkeypatch.setattr(force_restart_server, "_layer2_is_up", lambda: True)
    monkeypatch.setattr(force_restart_server._drain_wait, "stop_layer3", r.stop_layer3)
    monkeypatch.setattr(force_restart_server.shutdown_server, "execute", r.l2)
    monkeypatch.setattr(force_restart_server.start_server, "execute", r.start)
    monkeypatch.setattr(force_restart_server.time, "sleep", lambda s: None)
    out = force_restart_server.execute({}, "dev1")
    assert r.calls == ["layer3", "layer2", "start"] and out["status"] == "success"
    assert "Layer 3 stop: stopped in 25s" in out["msg"]


def test_force_restart_when_layer2_is_down_does_not_wait_for_layer3(monkeypatch):
    r = Recorder(OK)
    monkeypatch.setattr(force_restart_server, "_layer2_is_up", lambda: False)
    monkeypatch.setattr(force_restart_server._drain_wait, "stop_layer3", r.stop_layer3)
    monkeypatch.setattr(force_restart_server.start_server, "execute", r.start)
    out = force_restart_server.execute({}, "dev1")
    assert r.calls == ["start"] and out["status"] == "success"


# ── the bridge split ────────────────────────────────────────────────────────

class FakeRef:
    def __init__(self, answers=None):
        self.sets = []; self.answers = list(answers or [])

    def set(self, d):  self.sets.append(d)
    def get(self):     return self.answers.pop(0) if self.answers else {"status": "success"}


def test_send_icl_writes_a_pending_command_and_returns_the_reference(monkeypatch):
    ref = FakeRef()
    monkeypatch.setattr(_icl_bridge.db, "reference", lambda path: ref, raising=False)
    got = _icl_bridge.send_icl("dev1", "shutdown_server_instance")
    assert got is ref and ref.sets == [{"action": "shutdown_server_instance", "args": {}, "status": "pending"}]


def test_send_icl_refuses_a_non_icl_action():
    with pytest.raises(ValueError):
        _icl_bridge.send_icl("dev1", "force_shutdown")


def test_send_icl_and_wait_still_works_as_before(monkeypatch):
    ref = FakeRef([{"status": "pending"}, {"status": "success", "result_msg": "ok"}])
    monkeypatch.setattr(_icl_bridge.db, "reference", lambda path: ref, raising=False)
    monkeypatch.setattr(_icl_bridge.time, "sleep", lambda s: None)
    out = _icl_bridge.send_icl_and_wait("dev1", "shutdown_server_instance", timeout=5)
    assert out["status"] == "success"


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
