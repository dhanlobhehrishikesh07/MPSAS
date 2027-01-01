"""A5 part 26: run the real auto_6d4_gui.py (real gui.App, real ServerThreadManager, real Tk loop) with a fake core.
Run from the repository root: xvfb-run -a python audit/evidence/A5za_checks.py
Each run uses its own temporary copy. No Firebase, Drive or Windows.
present: the test file name appears in the log. absent: it never does, but something else holds the stop open.
idle: it never does and nothing is in flight. stoperr: present, and one step of the stop raises."""
import json, os, pathlib, runpy, shutil, subprocess, sys, tempfile, threading, time
sys.dont_write_bytecode = True
FNAME = "big_test_6D_cX.bin"


def child(check, case):
    sys.path[:0] = [".", "tests"]
    import threads, gui, debug_logger as log
    from sync_engine import engine_settings, stop_status
    from test_stop_closer import ProgressCore
    here = pathlib.Path.cwd()
    stop_status.STATUS_PATH, stop_status.FORCE_FLAG_PATH = here / "s.json", here / "f.flag"
    engine_settings.SETTINGS_PATH = here / "es.json"

    class Core(ProgressCore):
        def start_monitor(self, k):
            super().start_monitor(k)
            if case in ("present", "stoperr"):
                log.info(f"uploading {FNAME}")

        def mark_offline(self, n):
            if case == "stoperr":
                (here / "raised.txt").write_text("mark_offline raised")
            super().mark_offline(n)

        def drain_top_level(self, *a, **k):
            if self.drain_gate is not None:
                threading.Timer(30, self.drain_gate.set).start()   # the stop is held for 30 s
            return super().drain_top_level(*a, **k)

    fake = Core()
    fake.drain_gate = None if case == "idle" else threading.Event()
    if case == "stoperr":
        fake.fail = {"mark_offline"}
    threads.core = fake
    gui.tm.thread_manager = threads.ServerThreadManager()
    gui.core.init_firebase = lambda: False
    sys.argv = ["auto_6d4_gui.py", check, FNAME, "0"]
    runpy.run_path("auto_6d4_gui.py", run_name="__main__")


def main():
    root = pathlib.Path.cwd()
    runs = [(c, k) for k in ("present", "absent", "idle") for c in ("1", "2", "3a", "3b")] + [("1", "stoperr")]
    jobs = []
    for check, case in runs:
        d = pathlib.Path(tempfile.mkdtemp()) / "repo"
        shutil.copytree(root, d, ignore=shutil.ignore_patterns(".git", "docs", "logs", "auto_results", "__pycache__"))
        jobs.append((check, case, d, subprocess.Popen(
            [sys.executable, str(pathlib.Path(__file__).resolve()), "child", check, case],
            cwd=d, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)))
    for check, case, d, p in jobs:
        try:
            p.communicate(timeout=280)
            r = json.loads((d / "auto_results" / f"check_{check}.json").read_text())
        except Exception as e:
            p.kill(); print(check, case, "NO RESULT", repr(e)); continue
        x = r["details"]
        print(f"check {check:2} {case:7} pass={r['pass']!s:5} upload_seen={x.get('upload_seen_in_log')} "
              f"seconds={r['seconds']} notes={len(r['notes'])} "
              f"stop_step_raised={(d / 'raised.txt').exists()}")
        if case == "stoperr" or (case == "absent" and check == "1"):
            print("   observed:", r.get("observed")); print("   notes:", [n[:120] for n in r["notes"]])


if __name__ == "__main__":
    child(*sys.argv[2:4]) if sys.argv[1:2] == ["child"] else main()
