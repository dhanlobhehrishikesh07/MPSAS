"""A5 part 4: command handlers and local bridge, real code with fake Firebase/process. Run from repo root."""
import os, sys, tempfile, threading, time, types
ROOT = os.getcwd(); sys.path.insert(0, ROOT)
from unittest import mock
fa = types.ModuleType("firebase_admin"); fa.db = mock.MagicMock(); fa.credentials = mock.MagicMock(); fa._apps = {}
sys.modules.update({"firebase_admin": fa, "firebase_admin.db": fa.db})
import debug_logger
for n in ("debug", "info", "warning", "error", "section"):
    setattr(debug_logger, n, lambda *a, **k: None)
import psutil, setup, cc_bridge, icl_loader
from scl_handlers import start_server, shutdown_server, _pid_lock
os.chdir(tempfile.mkdtemp())

# 1: two starts both pass the "not running" check before either takes the lock
launched, real = [], _pid_lock.acquire
def late():                      # the second start runs completely between check and lock of the first
    _pid_lock.acquire = real
    start_server.execute({}, "d")
    return real()
with mock.patch("subprocess.Popen", lambda *a: launched.append(1) or mock.Mock(pid=os.getpid())):
    _pid_lock.acquire = late
    start_server.execute({}, "d")
print("F-050 processes launched:", len(launched))

# 2: terminate is refused, PID file is removed anyway
open("current_run.pid", "w").write(str(os.getpid()))
with mock.patch("psutil.Process", side_effect=psutil.AccessDenied()):
    r = shutdown_server.execute({}, "d")
print("F-051 status:", r["status"], "| pid file left:", os.path.exists("current_run.pid"))

# 3: child dies at once, start still reports success
dead = mock.Mock(pid=2**22 + 12345); dead.poll.return_value = 1
with mock.patch("subprocess.Popen", return_value=dead):
    print("F-052 status for a dead child:", start_server.execute({}, "d")["status"])
os.path.exists("current_run.pid") and os.remove("current_run.pid")

# 4: sender clock 2 minutes behind receiver: a fresh command is refused
ref = mock.MagicMock(); fa.db.reference.return_value = ref; icl_loader.db = fa.db
icl_loader._active_handle = {"device_name": "d"}
ev = types.SimpleNamespace(path="/", data={"status": "pending", "cmd_id": "x", "issued_at": time.time() - 120,
                                           "action": "start_server_instance"})
icl_loader._process_instance_command(ev, mock.Mock())
print("F-053 fresh command, skewed clock:", ref.update.call_args[0][0])

# 5: one silent local client blocks the bridge for everyone
import socket
cc_bridge.PORT = 0 or 16047
threading.Thread(target=cc_bridge.run_state_server, args=(lambda: {"ok": 1},), daemon=True).start(); time.sleep(0.5)
print("F-054 before:", cc_bridge.fetch_state())
silent = socket.create_connection(("localhost", cc_bridge.PORT)); time.sleep(0.3)
got = []
t = threading.Thread(target=lambda: got.append(cc_bridge.fetch_state()), daemon=True); t.start(); t.join(5)
print("F-054 with a silent client, answered within 5 s:", bool(got))
silent.close()

# 6: package list probes a module that google-auth already provides
print("F-055 probe for google-auth-httplib2:", dict((p, m) for m, p in setup.REQUIRED_PACKAGES)["google-auth-httplib2"])
