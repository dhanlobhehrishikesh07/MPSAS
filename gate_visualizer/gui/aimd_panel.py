"""
gui/aimd_panel.py

A dedicated, always-visible explanation of the AIMD (Additive-Increase /
Multiplicative-Decrease) behaviour driving every gate, shown two ways at
once:

  1. A live sawtooth strip per gate: current_limit plotted tick-by-tick as
     playback proceeds. Because AIMD ramps *up* slowly (small constant
     steps -- the classic gentle staircase) and drops *down* instantly by a
     multiplicative factor the moment the gate is unhealthy, the trace
     draws the textbook AIMD sawtooth in real time, with the floor and
     safety_ceiling drawn as reference lines and the WARNING band shaded.

  2. A compact schematic strip beneath it: a single glowing bar that
     literally grows a little on every "increase" tick and instantly
     collapses on every "decrease" tick, with a floating label explaining
     which is happening ("+5% additive increase" / "x0.5 multiplicative
     decrease -- gate overloaded") -- so the AIMD mechanism itself is
     legible even to someone who has never seen the log format.

Pure Tkinter Canvas drawing, no external plotting dependency, consistent
with the rest of this app.
"""

from __future__ import annotations

import time
import tkinter as tk
from collections import deque
from typing import Deque, Dict, List, Optional, Tuple

from . import theme
from core.models import TickFrame

HISTORY_LEN = 240          # how many ticks of history each sawtooth keeps on screen
STRIP_H = 92
SCHEMATIC_H = 46


class _GateAimdStrip(tk.Frame):
    """One gate's sawtooth history + schematic AIMD bar."""

    def __init__(self, master, gate_name: str, color: str, **kw):
        super().__init__(master, bg=theme.PANEL_BG, **kw)
        self.gate_name = gate_name
        self.color = color
        self.history: Deque[Tuple[float, Optional[str]]] = deque(maxlen=HISTORY_LEN)
        self.floor = None
        self.ceiling = None
        self.warn_frac = 0.80

        # schematic animation state
        self._bar_frac = 0.0          # 0..1, smoothed toward target
        self._bar_target = 0.0
        self._flash_until = 0.0
        self._flash_kind = None       # "increase" | "decrease"
        self._last_action_seen = None

        tk.Label(self, text=gate_name, bg=theme.PANEL_BG, fg=color,
                 font=theme.FONT_TITLE).pack(anchor="w", padx=6, pady=(4, 0))

        self.strip = tk.Canvas(self, height=STRIP_H, bg=theme.PANEL_BG_ALT,
                                highlightthickness=0)
        self.strip.pack(fill="x", padx=6, pady=(2, 2))

        self.schematic = tk.Canvas(self, height=SCHEMATIC_H, bg=theme.PANEL_BG_ALT,
                                    highlightthickness=0)
        self.schematic.pack(fill="x", padx=6, pady=(0, 6))

        self.strip.bind("<Configure>", lambda e: self._redraw_strip())
        self.schematic.bind("<Configure>", lambda e: self._redraw_schematic())

    # -- data feed ----------------------------------------------------------
    def push(self, g):
        if g is None:
            return
        self.floor = g.floor
        self.ceiling = g.safety_ceiling
        self.history.append((g.current_limit if g.current_limit is not None else 0.0,
                              g.last_action))

        if g.last_action in ("increase", "decrease") and g.last_action != self._last_action_seen:
            self._flash_kind = g.last_action
            self._flash_until = time.time() + (0.9 if g.last_action == "decrease" else 0.6)
        self._last_action_seen = g.last_action

        ceil = self.ceiling or (g.current_limit or 1) * 1.5 or 1.0
        self._bar_target = max(0.0, min(1.0, (g.current_limit or 0.0) / ceil))
        self._redraw_strip()

    def tick_animation(self):
        # ease the schematic bar toward its target: fast collapse, slow rise,
        # which mirrors the additive-increase / multiplicative-decrease shape
        if self._bar_frac < self._bar_target:
            self._bar_frac += (self._bar_target - self._bar_frac) * 0.12 + 0.002
        else:
            self._bar_frac += (self._bar_target - self._bar_frac) * 0.6
        self._bar_frac = max(0.0, min(1.0, self._bar_frac))
        self._redraw_schematic()

    # -- drawing --------------------------------------------------------------
    def _redraw_strip(self):
        c = self.strip
        c.delete("all")
        w = c.winfo_width() or 400
        h = STRIP_H
        if not self.history:
            c.create_text(w / 2, h / 2, text="(no data yet)", fill=theme.TEXT_DIM,
                           font=theme.FONT_MONO_SM)
            return
        ceil = self.ceiling or max((v for v, _ in self.history), default=1.0) * 1.2 or 1.0
        floor = self.floor or 0.0
        span = max(ceil - floor, 1e-6)

        def y_of(v):
            frac = max(0.0, min(1.0, (v - floor) / span))
            return h - 6 - frac * (h - 16)

        # warning band shading
        warn_y = y_of(floor + span * self.warn_frac)
        c.create_rectangle(0, 6, w, warn_y, fill=theme.PANEL_BG, outline="")
        c.create_line(0, warn_y, w, warn_y, fill=theme.WARN_YELLOW, dash=(3, 3))
        c.create_text(w - 4, warn_y - 8, text="warning", fill=theme.WARN_YELLOW,
                       font=theme.FONT_MONO_SM, anchor="e")

        # floor / ceiling reference lines
        c.create_line(0, y_of(ceil), w, y_of(ceil), fill=theme.GRID)
        c.create_text(4, y_of(ceil) + 8, text=f"ceiling {ceil:.2f}", fill=theme.TEXT_DIM,
                       font=theme.FONT_MONO_SM, anchor="w")
        c.create_line(0, y_of(floor), w, y_of(floor), fill=theme.GRID)
        c.create_text(4, y_of(floor) - 8, text=f"floor {floor:.2f}", fill=theme.TEXT_DIM,
                       font=theme.FONT_MONO_SM, anchor="w")

        n = len(self.history)
        step = w / max(1, HISTORY_LEN - 1)
        x0off = (HISTORY_LEN - n) * step
        pts: List[float] = []
        for i, (v, action) in enumerate(self.history):
            x = x0off + i * step
            y = y_of(v)
            pts.extend([x, y])
            if action == "decrease":
                c.create_line(x, 6, x, h - 6, fill=theme.BAD_RED, width=1, dash=(2, 2))
                c.create_oval(x - 3, y - 3, x + 3, y + 3, fill=theme.BAD_RED, outline="")
            elif action == "increase" and i == n - 1:
                c.create_oval(x - 3, y - 3, x + 3, y + 3, fill=theme.OK_GREEN, outline="")
        if len(pts) >= 4:
            c.create_line(*pts, fill=self.color, width=2, smooth=False)

    def _redraw_schematic(self):
        c = self.schematic
        c.delete("all")
        w = c.winfo_width() or 400
        h = SCHEMATIC_H
        pad = 6
        bar_w = (w - 2 * pad) * self._bar_frac

        flashing = time.time() < self._flash_until
        bar_color = self.color
        label = "AIMD: additive increase (+5% per healthy tick)"
        if flashing and self._flash_kind == "decrease":
            bar_color = theme.BAD_RED
            label = "AIMD: MULTIPLICATIVE DECREASE x0.5 -- gate overloaded / breach detected"
        elif flashing and self._flash_kind == "increase":
            bar_color = theme.OK_GREEN
            label = "AIMD: additive increase step applied (+5%)"

        # track
        c.create_rectangle(pad, h / 2 - 8, w - pad, h / 2 + 8,
                            fill=theme.PANEL_BG, outline=theme.GRID)
        # fill bar (this IS the current_limit as a fraction of ceiling)
        if bar_w > 1:
            c.create_rectangle(pad, h / 2 - 8, pad + bar_w, h / 2 + 8,
                                fill=bar_color, outline="")
        # warning threshold marker on the schematic track too
        warn_x = pad + (w - 2 * pad) * 0.80
        c.create_line(warn_x, h / 2 - 12, warn_x, h / 2 + 12, fill=theme.WARN_YELLOW, width=2)

        c.create_text(pad, 8, text=label, fill=bar_color if flashing else theme.TEXT_DIM,
                       font=theme.FONT_MONO_SM, anchor="nw")


class AimdPanel(tk.Frame):
    """Stacks one _GateAimdStrip per real AIMD gate (excludes derived gate4)."""

    def __init__(self, master, **kw):
        super().__init__(master, bg=theme.PANEL_BG, **kw)
        tk.Label(self, text="AIMD behaviour -- additive increase / multiplicative decrease, per gate",
                 bg=theme.PANEL_BG, fg=theme.ACCENT, font=theme.FONT_TITLE).pack(
            anchor="w", padx=8, pady=(6, 2))
        self.strips: Dict[str, _GateAimdStrip] = {}
        self.container = tk.Frame(self, bg=theme.PANEL_BG)
        self.container.pack(fill="both", expand=True)

    def set_gate_names(self, names: List[str]):
        for w in list(self.strips.values()):
            w.destroy()
        self.strips = {}
        real = [n for n in names if n not in ("api_quota", "concurrency")]
        tail = [n for n in ("api_quota",) if n in names]
        for i, name in enumerate(real + tail):
            strip = _GateAimdStrip(self.container, name, theme.gate_color(i))
            strip.pack(fill="x", padx=4, pady=3)
            self.strips[name] = strip

    def update_from(self, frame: Optional[TickFrame]):
        if frame is None:
            return
        for name, strip in self.strips.items():
            strip.push(frame.gates.get(name))

    def tick_animation(self):
        for strip in self.strips.values():
            strip.tick_animation()
