"""A5 part 6 checks: real visualizer widgets, built-in data. Needs python3-tk.
Run from the repository root: xvfb-run -a python3 audit/evidence/A5f_checks.py"""
import sys, time, traceback
sys.dont_write_bytecode = True
sys.path.insert(0, "gate_visualizer")
import logging
from tkinter import messagebox
from core.models import ParsedRun, TickFrame, GateSnapshot, ChunkSample, LogEvent
from gui.app import App

messagebox.showinfo = lambda *a, **k: None
errors = []
ticks = []
for i in range(10):
    g = GateSnapshot("bandwidth", current_limit=2 + i, floor=1, safety_ceiling=20,
                     last_action="decrease" if i == 9 else "increase")
    ticks.append(TickFrame(tick=i + 1, ts=1000 + 60 * i, gates={"bandwidth": g},
                           samples=[ChunkSample(1000 + 60 * i, "bandwidth", True, 100)]))
events = [LogEvent(t.ts, "tick%d" % t.tick, "INFO", "warning", None, "m") for t in ticks]
run = ParsedRun(start_ts=1000, end_ts=1540, ticks=ticks, events=events, gate_names=["bandwidth"])

app = App(logging.getLogger("t"))
app.report_callback_exception = lambda *e: errors.append("".join(traceback.format_exception(*e)))
def pump(seconds):
    end = time.time() + seconds
    while time.time() < end:
        app.update(); time.sleep(0.005)

p = app.sender_panel
p._on_parsed(run); pump(0.3)
strip = p.aimd.strips["bandwidth"]

strip.history.clear(); p.engine.set_speed(0.25); p._toggle_play(); pump(2)
print("1. 2 s of play, still on tick %d: sawtooth points = %d (ticks passed: 1)"
      % (p.engine.current_tick_index() + 1, len(strip.history)))
p._toggle_play()

p._seek(1.0); pump(0.1); p._seek(0.0); pump(0.1)
print("2. after seek back to the start: sawtooth still holds limits up to", max(v for v, _ in strip.history))

p._seek(1.0); pump(0.1); p._step(-5); pump(0.1)
text = p.console.text.get("1.0", "end")
print("3. after stepping back to tick %d: console still shows tick10 = %s"
      % (p.engine.current_tick_index() + 1, "tick10" in text))

c = app.combined_canvas; c._dots.clear(); pump(0.5)
print("4. paused: moving droplets on the Full Pipeline tab =", len(c._dots), "| playing =", p.engine.playing)
print("Tk callback errors:", len(errors), errors[:1])
app.destroy()
