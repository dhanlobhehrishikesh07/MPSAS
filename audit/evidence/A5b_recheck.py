"""Re-check of A5 part 1 findings F-029 (through the real journal replay), F-031 and F-032.
Run from the repository root:  python audit/evidence/A5b_recheck.py
Level: simulated."""
import os, subprocess, sys, tempfile, types
from pathlib import Path
sys.path.insert(0, os.getcwd())
from sync_engine import inventory as I, apply_ops as A, replay as P

tmp = Path(tempfile.mkdtemp()); (tmp / "Server" / "p").mkdir(parents=True)
victim = tmp / "victim"; victim.mkdir(); (victim / "keep.txt").write_text("x")
inv = {"folders": {"u1": {"name": "../../victim", "parent_id": "root"}}, "files": {}}
I.SERVER_DIR = tmp / "Server"
I.get_local_inventory = A.get_local_inventory = lambda p: inv
A.save_local_inventory = lambda p, i: None
P._fb_get = lambda path: {"0001": {"action": "DELETE", "uuid": "u1", "origin": "other", "meta": {"recursive": True}}}
P.get_checkpoint = lambda p: ""; P.set_checkpoint = lambda *a: None
P.get_last_applied_gsid = lambda k: ""; P.set_last_applied_gsid = lambda *a: None
P.get_device_name = lambda: "me"
P.replay_journal("p")
print("F-029: journal DELETE removed a folder outside Server:", not victim.exists())

from scl_handlers import shutdown_server, force_shutdown
os.chdir(tmp)
other = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
Path("current_run.pid").write_text(str(other.pid))
res = shutdown_server.execute({}, "dev")
other.wait(10)
print("F-031: unrelated process ended:", other.returncode is not None, "| reported:", res["status"])

force_shutdown._drain_wait.stop_layer3 = lambda d: {"summary": "CUT at the limit"}
force_shutdown.shutdown_server.execute = lambda a, d: {"status": "failed"}
force_shutdown.shutdown_layer1.execute = lambda a, d: {"status": "failed"}
print("F-032: status when every layer failed:", force_shutdown.execute({}, "dev")["status"])
