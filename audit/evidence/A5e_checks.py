"""A5 part 5 checks. Run from the repository root; works on a throwaway copy."""
import pathlib, shutil, subprocess, sys, tempfile

copy = pathlib.Path(tempfile.mkdtemp()) / "r"
shutil.copytree(".", copy, ignore=shutil.ignore_patterns(".git", "audit", "Server", "logs", "__pycache__"))

# 1. vtest_race_suite: does it stay inside its scratch folder?
r = subprocess.run([sys.executable, "vtest_race_suite.py"], cwd=copy, capture_output=True, text=True, timeout=250)
print("vtest exit", r.returncode, "|", [l for l in r.stdout.splitlines() if l.startswith("RESULT")])
print("left in the app's Server folder:", sorted(p.relative_to(copy).as_posix() for p in (copy / "Server").rglob("*")))

# 2. auto_6d4 check 5: the restart command FAILS. Fakes replace Firebase, the app and the clock.
probe = r'''
import itertools, time, auto_6d4 as a
class P:
    def poll(self): return None
    def kill(self): pass
ticks = itertools.count(1000, 5)
a.time.time = lambda: next(ticks); a.time.sleep = lambda s: None
a.DEV = "PC"; a.start_layer1 = lambda off: P(); a.wait_upload = lambda off, f: True
a.send = lambda action: ("leaf", "c1"); a.wait_cmd = lambda *x: {"status": "success"}
a.node = lambda path: None if path.endswith("progress") else {"status": "failed", "cmd_id": "c1", "result_msg": "restart failed"}
a.log_text = lambda off: "[SCL:DrainWait] Layer 3 stop sent\nShutdownInstance\n[Pending] 1 file"
r = a.remote_check("5", "force_restart_server", "proj", 1024)
print("check 5 pass =", r["pass"], "| command status =", r["details"]["command_result"]["status"], "| notes =", r["notes"])
'''
(copy / "proj").mkdir()
r = subprocess.run([sys.executable, "-c", probe], cwd=copy, capture_output=True, text=True, timeout=60)
print(r.stdout.strip().splitlines()[-1] if r.stdout else r.stderr[-800:])

# 3. sim_engine edge cases
probe = r'''
from gate_visualizer.core.sim_engine import SimEngine
from gate_visualizer.core.models import ParsedRun
e = SimEngine(); e.play(); e.advance(1); e.step(1); e.seek_fraction(2)
print("no run:", e.current_tick_index(), e.current_frame(), e.total_span)
e.set_run(ParsedRun(source_path="x", role_label="r")); e.play(); e.advance(1); e.step(-1)
print("empty run:", e.current_tick_index(), e.current_frame(), e.fraction())
'''
r = subprocess.run([sys.executable, "-c", probe], cwd=copy, capture_output=True, text=True, timeout=60)
print((r.stdout + r.stderr[-500:]).strip())
shutil.rmtree(copy.parent)
