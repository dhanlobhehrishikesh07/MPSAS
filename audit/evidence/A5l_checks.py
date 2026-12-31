"""A5 part 12: failure cases for gui.py, with the real window on a virtual display.
Run from a COPY of the repository (importing the app creates folders): xvfb-run -a python audit/evidence/A5l_checks.py
Needs tkinter and the project's Google libraries. Firebase, Drive, the bridge and message boxes are fakes."""
import logging, pathlib, sys, tempfile, threading, time
sys.dont_write_bytecode = True
sys.path.insert(0, ".")
import debug_logger
debug_logger.logger.setLevel(logging.CRITICAL + 1)
import core, gui, icl_loader
from sync_engine import infra_stream

boxes = []
for n in ("showinfo", "showwarning", "showerror"):
    setattr(gui.messagebox, n, lambda *a, _n=n, **k: boxes.append((_n,) + a))
online = [False]
core.init_firebase = lambda: online[0]
attached = []
icl_loader.attach = lambda **k: attached.append(1)
gui.cc_bridge.fetch_state = lambda log=None: None
app = gui.App()

def pump(seconds):
    app.after(int(seconds * 1000), app.quit); app.mainloop()
pump(1); print("window built")

print("--- key loaded from the window after the start-up retries ran out")
pump(30)
print("attached before the key was loaded:", len(attached))
tmp = pathlib.Path(tempfile.mkdtemp()); (tmp / "k.json").write_text("{}")
core.APP_DIR = tmp
online[0] = True
app._e_key.delete(0, "end"); app._e_key.insert(0, str(tmp / "k.json"))
app._load_key(); pump(5)
print("key load reported:", boxes[-1][0], boxes[-1][2], "| remote control attached:", len(attached))

print("--- project with a numeric name")
core.read_projects = lambda: [[1, "007"]]
asked = []
core.replay_journal = asked.append
app._refresh_proj_list()
app._proj_tree.selection_set(app._proj_tree.get_children()[0])
app._do_force_replay(); pump(0.5)
print("selected project: '007' | replay asked for:", repr(asked[0]))

print("--- a background data update while a project is selected (Projects tab open)")
app._proj_tree.selection_set(app._proj_tree.get_children()[0])
i = app._tab_index_by_label[" Projects "]
app.nb.tab(i, state="normal"); app.nb.select(i)
print("Projects tab showing:", app.nb.index(app.nb.select()) == i)
before = len(app._proj_tree.selection()); app._on_firebase_update()
print("selected rows before:", before, "| after:", len(app._proj_tree.selection()))

print("--- Refresh list while the local bridge is unavailable")
state = {"PC-A": {}, "PC-B": {}}
app._cc_apply_device_list(state); app._cc_vars["PC-B"].set(1)
app._cc_refresh_device_list(); pump(1)
print("devices listed after refresh:", len(app._cc_vars))
app._cc_apply_bridge_state(state); app._cc_apply_bridge_state(state)
print("bridge back: devices:", len(app._cc_vars), "| PC-B still ticked:", bool(app._cc_vars["PC-B"].get()))

print("--- one journal entry with a text timestamp")
good = {"timestamp": 1700000000, "action": "CREATE"}
app._populate_journal({"3": good, "2": dict(good, timestamp="2026-01-01 10:00:00"), "1": good})
print("entries given: 3 | rows shown:", len(app._jrn_tree.get_children()))

print("--- a slow Firebase write while sending a command (3 s delay faked)")
gui.command_center.send_command = lambda **k: (time.sleep(3), {d: True for d in k["targets"]})[1]
gui.messagebox.askyesno = lambda *a, **k: True
ticks = []
def tick():
    ticks.append(time.time()); app.after(100, tick)
app._cc_vars["PC-A"].set(1)
tick(); pump(0.5)
app.after(0, app._cc_send, next(a for a, m in gui.ACTIONS.items() if not m["destructive"])); pump(4)
print("longest pause in the window's own timer: %.1f s" % max(b - a for a, b in zip(ticks, ticks[1:])))

print("--- project name containing a slash")
writes = {}
infra_stream.SERVER_DIR = tmp / "Server"
infra_stream.ensure_dirs = lambda: None
infra_stream._fb_ref = lambda p: type("R", (), {"update": lambda s, d: writes.update(d)})()
msg = infra_stream.register_project("a/b")
print(msg, "| database keys:", sorted(writes), "| folder made:", (tmp / "Server" / "a" / "b").is_dir())
app.destroy()
