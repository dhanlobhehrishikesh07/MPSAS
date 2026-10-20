"""
tests/test_run_state.py
───────────────────────
Task 6C: sync_engine.run_state, the engine's run marker (clean-stop detection
and the catch-up scan watermark).

Run with pytest, or one file on its own:  python tests/test_run_state.py
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sync_engine import run_state                               # noqa: E402


def _path(tmp_path, monkeypatch):
    p = tmp_path / "engine_run_state.json"
    monkeypatch.setattr(run_state, "RUN_STATE_PATH", p)
    return p


def test_first_run_has_no_previous_state_and_nothing_to_scan(tmp_path, monkeypatch):
    p = _path(tmp_path, monkeypatch)
    info = run_state.begin_run("S1")
    assert info["first_run"] is True and info["unclean"] is False and info["scan_since"] is None
    st = json.loads(p.read_text())
    assert st["running"] is True and st["server_name"] == "S1" and st["format"] == 1
    assert st["scan_watermark"] == st["started_at"], "the first run's start is the first watermark"


def test_a_clean_stop_clears_the_marker_and_moves_the_watermark_up(tmp_path, monkeypatch):
    p = _path(tmp_path, monkeypatch)
    first = run_state.begin_run("S1")
    run_state.end_run(scans_complete=True)
    st = json.loads(p.read_text())
    assert st["running"] is False and "stopped_at" in st
    second = run_state.begin_run("S1")
    assert second["unclean"] is False and second["first_run"] is False
    assert second["scan_since"] == first["started_at"], "next scan looks back to the previous run's start"
    run_state.end_run(True)
    third = run_state.begin_run("S1")
    assert third["scan_since"] == second["started_at"]


def test_no_clean_stop_means_the_next_start_is_recovery_and_the_watermark_stays(tmp_path, monkeypatch):
    _path(tmp_path, monkeypatch)
    a = run_state.begin_run("S1")                 # run A ... crashes (end_run never called)
    b = run_state.begin_run("S1")
    assert b["unclean"] is True
    assert b["scan_since"] == a["started_at"]
    c = run_state.begin_run("S1")                 # run B also crashes
    assert c["unclean"] is True
    assert c["scan_since"] == a["started_at"], "two crashes in a row: the window still reaches back to A"


def test_an_incomplete_scan_keeps_the_watermark_back_so_the_scan_repeats(tmp_path, monkeypatch):
    _path(tmp_path, monkeypatch)
    a = run_state.begin_run("S1")
    run_state.end_run(scans_complete=False)
    b = run_state.begin_run("S1")
    assert b["unclean"] is False
    assert b["scan_since"] == a["started_at"]
    run_state.end_run(scans_complete=False)
    c = run_state.begin_run("S1")
    assert c["scan_since"] == a["started_at"], "still the old watermark: nothing was ever fully scanned"
    run_state.end_run(scans_complete=True)
    d = run_state.begin_run("S1")
    assert d["scan_since"] == c["started_at"], "a complete scan finally moves it"


def test_unreadable_or_newer_state_is_moved_aside_and_treated_as_unclean(tmp_path, monkeypatch):
    p = _path(tmp_path, monkeypatch)
    for junk in ("not json", "[1]", '{"running": "yes"}', json.dumps({"format": 99, "running": False})):
        p.write_text(junk, encoding="utf-8")
        info = run_state.begin_run("S1")
        assert info["unclean"] is True and info["scan_since"] is None, junk
        assert (tmp_path / "engine_run_state.json.bad").exists()
        (tmp_path / "engine_run_state.json.bad").unlink()
        run_state.end_run(True)


def test_end_run_without_a_marker_does_nothing(tmp_path, monkeypatch):
    p = _path(tmp_path, monkeypatch)
    run_state.end_run(True)
    assert not p.exists()
    run_state.begin_run("S1")
    run_state.end_run(True)
    before = p.read_text()
    run_state.end_run(True)
    assert p.read_text() == before


def test_a_failed_write_never_corrupts_the_previous_state_and_never_raises(tmp_path, monkeypatch):
    p = _path(tmp_path, monkeypatch)
    run_state.begin_run("S1")
    run_state.end_run(True)
    good = p.read_text()

    def boom(src, dst):
        raise OSError("disk full")
    monkeypatch.setattr(run_state.os, "replace", boom)
    info = run_state.begin_run("S1")              # logs the error, must not raise
    monkeypatch.undo()
    assert info["unclean"] is False
    assert p.read_text() == good, "the previous complete file is untouched"


def test_a_leftover_temp_file_is_harmless(tmp_path, monkeypatch):
    p = _path(tmp_path, monkeypatch)
    (tmp_path / "engine_run_state.json.tmp").write_text('{"running": tru', encoding="utf-8")
    info = run_state.begin_run("S1")
    assert info["first_run"] is True
    assert json.loads(p.read_text())["running"] is True


def test_current_reads_the_state_on_disk(tmp_path, monkeypatch):
    _path(tmp_path, monkeypatch)
    assert run_state.current() == {}
    run_state.begin_run("S1")
    assert run_state.current()["running"] is True


def test_the_core_facade_exports_the_run_state_functions():
    import core
    assert core.begin_run is run_state.begin_run and core.end_run is run_state.end_run


if __name__ == "__main__":
    sys.exit(__import__("pytest").main([__file__, "-q"]))
