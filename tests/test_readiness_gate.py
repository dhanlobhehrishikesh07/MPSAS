"""
tests/test_readiness_gate.py
────────────────────────────
Task 7: tests for the sender-side readiness gate (sync_engine/readiness.py) and
for the two places that call it (watcher._ProjectWatcher._trigger_sync and
pending_resume._resume_upload).

Before this file, no test ran the real gate: test_catch_up.py,
test_pending_stop_resume.py and _crash_child.py all replace it with
`lambda p: None`, so the gate could be deleted without any test failing.

What is faked: the clock and time.sleep (so the tests take milliseconds and are
never timing-dependent), the Windows exclusive-open probe (scripted results),
and the platform flag. What is real: the gate code, real files on disk (their
real size and modified time), the real watcher handler and the real
sender-uploading marks in state.py. The Windows logic is proven here on Linux;
a real Windows sharing violation is checked in task 14.

Run with pytest, or on its own:  python tests/test_readiness_gate.py
"""
import os
import sys
import types
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import pytest                                                    # noqa: E402

from sync_engine import readiness, state, watcher, pending_resume  # noqa: E402

CHUNK = 1024          # patched into readiness so a 4 KB file counts as huge
HUGE_BYTES = 4 * CHUNK          # exactly 4 chunks -> huge
SMALL_BYTES = 3 * CHUNK         # 3 chunks -> still small


# ── fakes ─────────────────────────────────────────────────────────────────────
class Clock:
    """Fake time: sleep() moves the clock; on_sleep(n) can change the file."""

    def __init__(self):
        self.now = 1000.0
        self.sleeps = []
        self.on_sleep = None

    def monotonic(self):
        return self.now

    def sleep(self, s):
        self.sleeps.append(s)
        self.now += s
        if self.on_sleep:
            self.on_sleep(len(self.sleeps))


class Probe:
    """Scripted exclusive-open probe: returns the given results in order, then
    repeats the last one."""

    def __init__(self, *results):
        self.results = list(results)
        self.calls = 0

    def __call__(self, path):
        i = min(self.calls, len(self.results) - 1)
        self.calls += 1
        return self.results[i]


class Logs:
    def __init__(self):
        self.warnings = []


@pytest.fixture
def env(tmp_path, monkeypatch):
    clock = Clock()
    monkeypatch.setattr(readiness, "time",
                        types.SimpleNamespace(monotonic=clock.monotonic, sleep=clock.sleep))
    monkeypatch.setattr(readiness, "CHUNK_SIZE", CHUNK)
    logs = Logs()
    monkeypatch.setattr(readiness.log, "warning", lambda m, *a, **k: logs.warnings.append(m))
    e = types.SimpleNamespace(clock=clock, logs=logs, tmp=tmp_path, mp=monkeypatch)
    return e


def _file(env, size, name="f.bin"):
    p = env.tmp / name
    p.write_bytes(b"x" * size)
    os.utime(p, (1_700_000_000, 1_700_000_000))
    return p


def _grow_on_sleep(env, path, times):
    """Make the file change (size and mtime) during the first `times` sleeps,
    like an external writer that is still writing."""
    def hook(n):
        if n <= times:
            with open(path, "ab") as f:
                f.write(b"y" * 10)
            os.utime(path, (1_700_000_000 + n, 1_700_000_000 + n))
    env.clock.on_sleep = hook


def _windows(env, on=True):
    env.mp.setattr(readiness, "_IS_WINDOWS", on)


# ── A. small files: one probe, no polling ─────────────────────────────────────
@pytest.mark.parametrize("windows", [False, True])
def test_small_file_one_probe_and_no_sleep(env, windows):
    _windows(env, windows)
    probe = Probe(True)
    env.mp.setattr(readiness, "_exclusive_open_probe", probe)
    p = _file(env, SMALL_BYTES)
    assert readiness.gate_before_dispatch(p) is None
    assert probe.calls == 1
    assert env.clock.sleeps == []


@pytest.mark.parametrize("windows", [False, True])
def test_small_file_probe_fails_still_returns_with_no_retry(env, windows):
    _windows(env, windows)
    probe = Probe(False)
    env.mp.setattr(readiness, "_exclusive_open_probe", probe)
    p = _file(env, SMALL_BYTES)
    readiness.gate_before_dispatch(p)          # must return, never raise
    assert probe.calls == 1, "a small file must not be retried (burst throughput)"
    assert env.clock.sleeps == []


def test_missing_file_is_treated_as_small_and_never_raises(env):
    probe = Probe(False)
    env.mp.setattr(readiness, "_exclusive_open_probe", probe)
    readiness.gate_before_dispatch(env.tmp / "does_not_exist.bin")
    assert probe.calls == 1
    assert env.clock.sleeps == []


def test_gate_never_raises_when_the_estimate_blows_up(env):
    probe = Probe(True)
    env.mp.setattr(readiness, "_exclusive_open_probe", probe)

    def boom(path):
        raise RuntimeError("stat exploded")
    env.mp.setattr(readiness, "_estimate_total_chunks", boom)
    assert readiness.gate_before_dispatch(_file(env, HUGE_BYTES)) is None
    assert probe.calls == 0 and env.clock.sleeps == []


# ── the size boundary: 3 chunks small, 4 chunks huge ──────────────────────────
def test_size_boundary_three_chunks_do_not_poll_four_chunks_do(env):
    _windows(env, False)
    env.mp.setattr(readiness, "_exclusive_open_probe", Probe(True))
    readiness.gate_before_dispatch(_file(env, SMALL_BYTES, "small.bin"))
    assert env.clock.sleeps == [], "3 chunks must take the fast small-file path"
    readiness.gate_before_dispatch(_file(env, HUGE_BYTES, "huge.bin"))
    assert len(env.clock.sleeps) >= 1, "4 chunks must go through the stability check"


# ── B. huge files ─────────────────────────────────────────────────────────────
def test_huge_file_waits_until_size_and_mtime_stop_changing(env):
    _windows(env, False)
    env.mp.setattr(readiness, "_exclusive_open_probe", Probe(True))
    p = _file(env, HUGE_BYTES)
    _grow_on_sleep(env, p, times=2)            # changes during polls 1 and 2
    readiness.gate_before_dispatch(p)
    # poll 1 changed, poll 2 changed, poll 3 unchanged -> stable at poll 3
    assert env.clock.sleeps == [readiness.READINESS_STABILITY_POLL_SECONDS] * 3


def test_huge_file_already_stable_needs_only_one_poll(env):
    _windows(env, False)
    env.mp.setattr(readiness, "_exclusive_open_probe", Probe(True))
    readiness.gate_before_dispatch(_file(env, HUGE_BYTES))
    assert env.clock.sleeps == [readiness.READINESS_STABILITY_POLL_SECONDS]


def test_huge_file_never_stable_stops_at_the_poll_cap_and_dispatches(env):
    _windows(env, False)
    env.mp.setattr(readiness, "_exclusive_open_probe", Probe(True))
    p = _file(env, HUGE_BYTES)
    _grow_on_sleep(env, p, times=10_000)       # never stops growing
    assert readiness.gate_before_dispatch(p) is None
    assert len(env.clock.sleeps) == readiness.READINESS_STABILITY_MAX_CHECKS


def test_gate_ceiling_after_stability_skips_the_probe_and_warns(env):
    _windows(env, True)
    probe = Probe(True)
    env.mp.setattr(readiness, "_exclusive_open_probe", probe)
    env.mp.setattr(readiness, "READINESS_GATE_MAX_SECONDS", 1.0)   # 10 polls = 3 s > 1 s
    p = _file(env, HUGE_BYTES)
    _grow_on_sleep(env, p, times=10_000)
    readiness.gate_before_dispatch(p)
    assert probe.calls == 0
    assert any("ceiling" in w for w in env.logs.warnings)


def test_windows_writer_holds_the_file_then_releases_retry_with_backoff(env):
    _windows(env, True)
    probe = Probe(False, False, False, True)   # held 3 times, then released
    env.mp.setattr(readiness, "_exclusive_open_probe", probe)
    readiness.gate_before_dispatch(_file(env, HUGE_BYTES))
    assert probe.calls == 4
    poll = readiness.READINESS_STABILITY_POLL_SECONDS
    delay = readiness.READINESS_PROBE_RETRY_DELAY_SECONDS
    assert env.clock.sleeps == [poll, delay, delay, delay]
    assert env.logs.warnings == [], "released in time -> no warning"


def test_windows_probe_never_succeeds_stops_at_the_attempt_cap_and_warns(env):
    _windows(env, True)
    probe = Probe(False)
    env.mp.setattr(readiness, "_exclusive_open_probe", probe)
    readiness.gate_before_dispatch(_file(env, HUGE_BYTES))
    assert probe.calls == readiness.READINESS_PROBE_RETRY_ATTEMPTS
    assert any("NOT obtained" in w for w in env.logs.warnings)


def test_windows_probe_stops_at_the_time_ceiling(env):
    _windows(env, True)
    probe = Probe(False)
    env.mp.setattr(readiness, "_exclusive_open_probe", probe)
    env.mp.setattr(readiness, "READINESS_GATE_MAX_SECONDS", 1.0)
    readiness.gate_before_dispatch(_file(env, HUGE_BYTES))
    # 0.3 s poll, probe+0.5 s (0.8 s), probe+0.5 s (1.3 s) -> over 1 s -> stop
    assert probe.calls == 2
    assert probe.calls < readiness.READINESS_PROBE_RETRY_ATTEMPTS
    assert any("NOT obtained" in w for w in env.logs.warnings)


def test_posix_huge_file_uses_stability_only_and_never_probes(env):
    _windows(env, False)
    probe = Probe(False)                       # would "fail" if it were ever asked
    env.mp.setattr(readiness, "_exclusive_open_probe", probe)
    readiness.gate_before_dispatch(_file(env, HUGE_BYTES))
    assert probe.calls == 0
    assert env.clock.sleeps == [readiness.READINESS_STABILITY_POLL_SECONDS]
    assert env.logs.warnings == []


# ── the real probe primitive ──────────────────────────────────────────────────
def test_real_probe_true_for_a_readable_file_false_for_missing_or_directory(env):
    p = _file(env, 10)
    assert readiness._exclusive_open_probe(p) is True
    assert readiness._exclusive_open_probe(env.tmp / "nope.bin") is False
    assert readiness._exclusive_open_probe(env.tmp) is False   # a directory cannot be opened


def test_real_probe_false_on_a_sharing_violation(env):
    p = _file(env, 10)

    def locked(path, mode="r"):
        raise PermissionError(13, "The process cannot access the file (sharing violation)")
    env.mp.setattr(readiness, "open", locked, raising=False)
    assert readiness._exclusive_open_probe(p) is False


# ── C. wiring: watcher._trigger_sync ──────────────────────────────────────────
class Wiring:
    def __init__(self, tmp, mp):
        self.calls = []
        self.tracked = None
        self.gate_raises = None
        w = watcher._ProjectWatcher("proj", __import__("threading").Event())
        w.proj_dir = tmp
        self.w = w
        rec = self.calls.append

        def gate(path):
            rec(("gate", path.name))
            if self.gate_raises:
                raise self.gate_raises
        mp.setattr(watcher, "gate_before_dispatch", gate)
        mp.setattr(watcher, "find_uuid_by_name", lambda *a, **k: self.tracked)
        mp.setattr(w, "_get_parent_uuid", lambda path: "root")
        real_mark = watcher._mark_sender_uploading
        real_unmark = watcher._unmark_sender_uploading

        def mark(k):
            rec(("mark", k))
            real_mark(k)

        def unmark(k):
            rec(("unmark", k))
            real_unmark(k)
        mp.setattr(watcher, "_mark_sender_uploading", mark)
        mp.setattr(watcher, "_unmark_sender_uploading", unmark)
        mp.setattr(watcher, "sync_create_file",
                   lambda project, path, parent, path_key=None: rec(("upload", path.name)))
        mp.setattr(watcher, "sync_create_folder",
                   lambda project, name, parent: rec(("folder", name)))

    def kinds(self):
        return [c[0] for c in self.calls]


@pytest.fixture
def wiring(tmp_path, monkeypatch):
    yield Wiring(tmp_path, monkeypatch), tmp_path
    for k in list(state._SENDER_UPLOADING):
        state._unmark_sender_uploading(k)


def test_watcher_runs_the_gate_before_the_in_flight_mark_and_the_upload(wiring):
    w, tmp = wiring
    p = tmp / "new.bin"
    p.write_bytes(b"abc")
    w.w._trigger_sync(p)
    assert w.kinds() == ["gate", "mark", "upload"], w.calls


def test_watcher_folder_skips_the_gate(wiring):
    w, tmp = wiring
    d = tmp / "subfolder"
    d.mkdir()
    w.w._trigger_sync(d)
    assert "gate" not in w.kinds()
    assert w.kinds() == ["mark", "folder", "unmark"], w.calls


def test_watcher_gate_crash_leaves_no_mark_and_no_upload(wiring):
    w, tmp = wiring
    p = tmp / "boom.bin"
    p.write_bytes(b"abc")
    w.gate_raises = RuntimeError("gate bug")
    w.w._trigger_sync(p)                       # must not propagate
    assert "upload" not in w.kinds() and "mark" not in w.kinds()
    assert not state._is_sender_uploading(str(p).lower())


def test_watcher_already_tracked_file_never_reaches_the_gate(wiring):
    w, tmp = wiring
    p = tmp / "known.bin"
    p.write_bytes(b"abc")
    w.tracked = "some-uuid"
    w.w._trigger_sync(p)
    assert w.calls == []


def test_watcher_duplicate_event_for_an_in_flight_upload_never_reaches_the_gate(wiring):
    w, tmp = wiring
    p = tmp / "busy.bin"
    p.write_bytes(b"abc")
    state._mark_sender_uploading(str(p).lower())
    w.w._trigger_sync(p)
    assert w.calls == []


# ── D. wiring: pending_resume._resume_upload ──────────────────────────────────
class _Desk:
    def __init__(self):
        self.done_ids = []

    def done(self, i):
        self.done_ids.append(i)


@pytest.fixture
def resume(tmp_path, monkeypatch):
    calls = []
    p = tmp_path / "resume.bin"
    p.write_bytes(b"abc")
    mp = monkeypatch
    mp.setattr(pending_resume, "find_uuid_by_name", lambda *a, **k: None)
    mp.setattr(pending_resume, "_is_sender_uploading", lambda k: False)
    mp.setattr(pending_resume, "_mark_sender_uploading", lambda k: calls.append("mark"))
    mp.setattr(pending_resume, "_unmark_sender_uploading", lambda k: calls.append("unmark"))
    mp.setattr(pending_resume, "sync_create_file",
               lambda project, path, parent, path_key=None: calls.append("upload") or True)
    entry = {"id": "e1", "path": str(p), "project": "proj", "parent_uuid": "root"}
    return mp, calls, entry


def test_resume_runs_the_gate_before_the_mark_and_the_upload(resume):
    mp, calls, entry = resume
    mp.setattr(pending_resume, "gate_before_dispatch", lambda path: calls.append("gate"))
    assert pending_resume._resume_upload(_Desk(), entry) == "resubmitted"
    assert calls == ["gate", "mark", "upload"]


def test_resume_still_uploads_when_the_gate_raises(resume):
    mp, calls, entry = resume

    def bad(path):
        calls.append("gate")
        raise RuntimeError("gate bug")
    mp.setattr(pending_resume, "gate_before_dispatch", bad)
    assert pending_resume._resume_upload(_Desk(), entry) == "resubmitted"
    assert calls == ["gate", "mark", "upload"]


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q", "-p", "no:cacheprovider"]))
