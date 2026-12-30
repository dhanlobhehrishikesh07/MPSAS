"""A5 experiments on real project functions, in a temporary folder, with harmless payloads.
Run from the repository root:  python audit/evidence/A5_checks.py
Level: simulated (no real Firebase, Windows or second computer)."""
import os, sys, tempfile, threading, time, types
from pathlib import Path
sys.path.insert(0, os.getcwd())
tmp = Path(tempfile.mkdtemp())

print("== F-029: received names become local paths")
from sync_engine import inventory as I, apply_ops as A
server = tmp / "Server"; (server / "p").mkdir(parents=True)
outside = tmp / "outside"
inv = {"files": {}, "folders": {}}
I.SERVER_DIR = server
I.get_local_inventory = A.get_local_inventory = lambda p: inv
A.save_local_inventory = lambda p, i: None
for label, name in (("relative", "../../outside"), ("absolute", str(outside))):
    A._apply_create_folder("p", "u1", {"name": name, "parent_id": "root"})
    print(f"{label} name: created outside the Server folder: {outside.is_dir()}")
    (outside / "keep.txt").write_text("x")
    A._apply_delete("p", "u1", {"recursive": True})
    print(f"{label} name: folder outside deleted by DELETE: {not outside.exists()}")

print("== F-009: bridge client loads whatever holds the port")
import cc_bridge
from multiprocessing.connection import Listener
marker = tmp / "marker"
class Harmless:
    def __reduce__(self): return (os.mkdir, (str(marker),))
with Listener((cc_bridge.HOST, cc_bridge.PORT), authkey=cc_bridge.AUTHKEY) as srv:
    def serve():
        with srv.accept() as c: c.send(Harmless())
    threading.Thread(target=serve, daemon=True).start()
    cc_bridge.fetch_state()
print("code chosen by the other process ran in the client:", marker.is_dir())

print("== F-030: stop command left over from a shutdown")
fb = types.ModuleType("firebase_admin"); fb.db = None
sys.modules.setdefault("firebase_admin", fb)
import icl_loader
from scl_handlers import _icl_bridge
node = {}
class Ref:
    def set(self, v): node.clear(); node.update(v)
    def update(self, v): node.update(v)
    def get(self): return dict(node)
_icl_bridge.db = icl_loader.db = types.SimpleNamespace(reference=lambda p: Ref())
_icl_bridge.send_icl("dev", "shutdown_server_instance")
print("fields written:", sorted(node))
calls = []
class Manager:
    state = "RUNNING"; server_name = "dev"
    def begin_stop(self, **k):
        calls.append(k); done = threading.Event(); done.set()
        return types.SimpleNamespace(done=done, error=None, requests=1, report={})
icl_loader._active_handle = {"device_name": "dev"}
real = time.time; time.time = lambda: real() + 86400   # next start, one day later
icl_loader._process_instance_command(types.SimpleNamespace(path="/", data=dict(node)), Manager())
time.time = real
print("day-old stop executed by the newly started engine:", bool(calls), "| status now:", node["status"])
