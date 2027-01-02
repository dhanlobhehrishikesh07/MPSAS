"""C6: checks from the full read of the window and script files.
Real project code run from a temporary copy; Firebase, dialogs and the bridge are faked where said.
Run from the repository root:
    xvfb-run -a python audit/evidence/A5zu_checks.py [path-to-python3.9]
Needs tkinter, watchdog, psutil, firebase-admin. Level: simulated (Linux, virtual screen)."""
import datetime, json, os, re, shutil, subprocess, sys, tempfile, threading, time
from pathlib import Path
sys.dont_write_bytecode = True
ROOT = Path.cwd()
PY39 = sys.argv[1] if len(sys.argv) > 1 else None


def copy_repo():
    d = Path(tempfile.mkdtemp()) / "r"
    shutil.copytree(ROOT, d, ignore=shutil.ignore_patterns(".git", "audit", "__pycache__", "logs"))
    return d


def python39():
    if not PY39:
        print("PY39 NOT RUN (no interpreter given)"); return
    r = subprocess.run([PY39, "-B", "-c", "import gui"], cwd=copy_repo(), capture_output=True, text=True)
    where = [l.strip() for l in r.stderr.splitlines() if l.strip().startswith("File ")][-1]
    print("PY39 exit", r.returncode, "|", r.stderr.strip().splitlines()[-1], "|", re.sub(r'.*/r/', '', where))


W = copy_repo(); os.chdir(W); sys.path.insert(0, str(W))
import firebase_admin
from firebase_admin import db
import gui, core, icl_loader, command_center
from sync_engine import replay

shown, out = [], []
for n in ("showinfo", "showwarning", "showerror"):
    setattr(gui.messagebox, n, lambda *a, _n=n, **k: shown.append((_n,) + a))
gui.messagebox.askyesno = lambda *a, **k: True
gui.App._bg_firebase_init = lambda self: None
gui.cc_bridge.fetch_state = lambda log=None: None
threading.excepthook = lambda a: None      # start-up refresh thread: no mainloop here
app = gui.App()


class Now:
    """Runs a thread body and after() callbacks at once, so no mainloop is needed."""
    def __init__(self, target=None, args=(), **k): self.f, self.a = target, args
    def start(self): self.f(*self.a)


def icl():
    calls, timers = [], []

    class Ref:
        def listen(self, cb):
            calls.append(1)
            raise ConnectionError("network unreachable")

    class Timer:
        def __init__(self, d, f, args=()): self.f, self.a = f, args
        def start(self): timers.append(self)

    real = db.reference, threading.Timer, core.init_firebase
    db.reference, threading.Timer, core.init_firebase = (lambda p: Ref()), Timer, (lambda: True)
    said = []
    info = gui.log.info
    gui.log.info = lambda m, *a: said.append(m)
    app._attach_icl_loader()
    while timers:
        t = timers.pop(0); t.f(*t.a)
    db.reference, threading.Timer, core.init_firebase = real
    gui.log.info = info
    print("ICL listen attempts", len(calls), "| window then logged:", [m for m in said if "attached" in m][-1][:45])
    icl_loader.detach()


def replay_complete():
    app._proj_tree.insert("", "end", iid="p", values=(1, "alpha", "x", "ok"))
    app._proj_tree.selection_set("p")
    real_t, real_after = threading.Thread, app.after
    for label, setup in (("journal not readable", None), ("the only entry fails to apply", 1)):
        saved = replay._fb_get, replay._apply_journal_entry
        if setup:
            replay._fb_get = lambda p: {"9999": {"uuid": "u1", "action": "CREATE", "origin": "other"}}
            def boom(*a): raise OSError("disk full")
            replay._apply_journal_entry = boom
        shown.clear()
        threading.Thread, app.after = Now, lambda ms, f, *a: f(*a)
        app._do_force_replay()
        threading.Thread, app.after = real_t, real_after
        replay._fb_get, replay._apply_journal_entry = saved
        print("REPLAY", label, "-> window says:", shown[0][2])


def load_key():
    firebase_admin.initialize_app(options={"databaseURL": "https://example.invalid"})
    bad = W / "other.json"; bad.write_text("this is not a key")
    app._e_key.delete(0, "end"); app._e_key.insert(0, str(bad)); shown.clear()
    app._load_key()
    print("KEY file that is not a key -> window says:", shown[0][2])


def command_centre():
    now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    def st(l3, action):
        tel = {"layer1_initiator_active": True, "layer2_gui_running": True,
               "layer3_core_sync_running": l3, "last_ping_timestamp": now}
        return {"pc1": {"telemetry": tel, "current_task": {},
                        "gui_control": {"status": "completed", "action": action}}}

    app._cc_apply_device_list(st(True, "start_server_instance"))
    app._cc_apply_bridge_state(st(False, "start_server_instance"))
    dot = app._cc_dot_true_color["pc1"]["l3"]
    print("COUNT after Layer 3 stopped: dot is", "red" if dot == gui.RED else dot, "| header says", app._cc_lbl_l3.cget("text"))
    n = len(app._cc_log_entries)
    app._cc_apply_bridge_state(st(False, "shutdown_server_instance"))
    print("CMDLOG a second command that ended 'completed' added", len(app._cc_log_entries) - n, "log lines")
    app._cc_apply_bridge_state(None)
    print("LIVE label with the bridge unreachable:", app._cc_lbl_live.cget("text"))
    real = command_center.send_command
    command_center.send_command = lambda **k: {d: False for d in k["targets"]}
    app._cc_vars["pc1"].set(1)
    app._cc_send("start_server_instance")
    command_center.send_command = real
    line = [l for l in app._activity_txt.get("1.0", "end").splitlines() if "sent to" in l]
    print("SENT when every write failed:", line[-1][11:] if line else "no line")


def log_filter():
    app._log_filter.set("ERROR")
    app._append_log_entries([{"level": "CRITICAL", "msg": "engine died"}, {"level": "ERROR", "msg": "one error"}])
    text = app._log_txt.get("1.0", "end")
    print("FILTER ERROR: error line shown", "one error" in text, "| critical line shown", "engine died" in text)
    app._log_filter.set("ALL")


def inventory():
    inv = core.get_local_inventory("alpha")
    for i in range(3000):
        inv["files"][f"u{i}"] = {"name": f"f{i}", "parent_id": "root", "size_bytes": 1}
    app._cb_inv_proj.set("alpha")
    stop = threading.Event()

    def writer():
        i = 0
        while not stop.is_set():
            inv["files"][f"n{i}"] = {"name": "new", "parent_id": "root"}
            i += 1; time.sleep(0.001)

    t = threading.Thread(target=writer); t.start()
    shown.clear()
    app._load_inventory()
    stop.set(); t.join()
    print("INVENTORY load during writes:", shown[0][2] if shown else "no error", "| rows shown",
          len(app._inv_tree.get_children()), "of at least 3000")


def docs_check():
    d = copy_repo()
    shutil.copytree(ROOT / "audit", d / "audit")
    reg = d / "docs/governance/DOCUMENT_REGISTER.md"
    text = reg.read_text(encoding="utf-8")
    row = next(l for l in text.splitlines() if re.match(r"\| DOC-\d+ \| \[", l))
    reg.write_text(text.replace(row, row + "\n" + re.sub(r"DOC-\d+", "DOC-999", row, count=1)), encoding="utf-8")
    run = lambda: subprocess.run([sys.executable, "-B", "tools/check_docs.py"], cwd=d, capture_output=True, text=True)
    r = run()
    print("DOCS same file listed under two IDs: exit", r.returncode, "|", r.stdout.strip()[-200:])
    reg.write_text(text.replace(row, re.sub(r"\]\([^)]+\)", "](DOCUMENT_REGISTER.md)", row, count=1)), encoding="utf-8")
    r = run()
    print("DOCS register link points to another file: exit", r.returncode, "|", r.stdout.strip()[-200:])


python39(); icl(); replay_complete(); load_key(); command_centre(); log_filter(); inventory()
docs_check()
sys.stdout.flush()
os._exit(0)
