"""
gui/pipeline_canvas.py

The centerpiece visualization: gates drawn as pipeline valves/knobs, connected
by pipes, with small animated droplets flowing through to represent chunk
samples (green = ok, red = failed). Pipe thickness and knob rotation reflect
each gate's current_limit relative to its floor/ceiling. Supports zoom
(mouse wheel / buttons) and pan (click-drag).
"""

from __future__ import annotations

import math
import random
import time
import tkinter as tk
from typing import Dict, List, Optional

from . import theme
from core.models import TickFrame, GateSnapshot

PIPE_Y = 170
KNOB_R = 34
GATE_SPACING = 230
MARGIN_LEFT = 130
POOL_SPLIT_X_OFFSET = 340


class _Droplet:
    __slots__ = ("gate_index", "birth", "duration", "ok", "lane")

    def __init__(self, gate_index: int, birth: float, duration: float, ok: bool, lane: float):
        self.gate_index = gate_index
        self.birth = birth
        self.duration = duration
        self.ok = ok
        self.lane = lane  # -1..1 vertical offset within the pipe, for spread


class PipelineCanvas(tk.Canvas):
    def __init__(self, master, **kw):
        super().__init__(master, bg=theme.BG, highlightthickness=0, **kw)
        self.gate_names: List[str] = []
        self.frame: Optional[TickFrame] = None
        self.scale = 1.0
        self.offset_x = 0
        self.offset_y = 0
        self._droplets: List[_Droplet] = []
        self._last_spawn_bucket = -1
        self._t0 = time.time()
        self._flash: Dict[str, float] = {}   # gate -> flash-until time (for DECREASE flare)

        self.bind("<MouseWheel>", self._on_wheel)          # Windows / macOS
        self.bind("<Button-4>", lambda e: self._zoom(1.1, e))   # Linux scroll up
        self.bind("<Button-5>", lambda e: self._zoom(0.9, e))   # Linux scroll down
        self.bind("<ButtonPress-1>", self._on_pan_start)
        self.bind("<B1-Motion>", self._on_pan_move)
        self.bind("<Configure>", lambda e: self.redraw())

        self._pan_start = None

    # -- public API -----------------------------------------------------
    def set_gate_names(self, names: List[str]):
        # Layout order: real AIMD gates first, then derived concurrency (gate4)
        ordered = [n for n in names if n not in ("api_quota", "concurrency")]
        tail = [n for n in ("api_quota",) if n in names]
        self.gate_names = ordered + tail + ["concurrency (gate4)"]

    def set_frame(self, frame: Optional[TickFrame]):
        prev = self.frame
        self.frame = frame
        if frame is None:
            return
        # flash a gate red briefly if it just decreased
        for name, g in frame.gates.items():
            if g.last_action == "decrease":
                self._flash[name] = time.time() + 0.6
        self._maybe_spawn_droplets(prev, frame)

    def zoom_in(self):
        self._zoom(1.2, None)

    def zoom_out(self):
        self._zoom(0.85, None)

    def reset_view(self):
        self.scale = 1.0
        self.offset_x = 0
        self.offset_y = 0
        self.redraw()

    # -- interaction ------------------------------------------------------
    def _on_wheel(self, event):
        factor = 1.1 if event.delta > 0 else 0.9
        self._zoom(factor, event)

    def _zoom(self, factor, event):
        self.scale = min(2.5, max(0.5, self.scale * factor))
        self.redraw()

    def _on_pan_start(self, event):
        self._pan_start = (event.x, event.y)

    def _on_pan_move(self, event):
        if self._pan_start is None:
            return
        dx = event.x - self._pan_start[0]
        dy = event.y - self._pan_start[1]
        self.offset_x += dx
        self.offset_y += dy
        self._pan_start = (event.x, event.y)
        self.redraw()

    # -- coordinate helpers ------------------------------------------------
    def _tx(self, x):
        return x * self.scale + self.offset_x

    def _ty(self, y):
        return y * self.scale + self.offset_y

    def _slot_x(self, i):
        return MARGIN_LEFT + i * GATE_SPACING

    # -- droplet spawning ---------------------------------------------------
    def _maybe_spawn_droplets(self, prev: Optional[TickFrame], frame: TickFrame):
        if not frame.samples:
            return
        # cap how many we actually animate per tick refresh to stay snappy
        cap = 24
        samples = frame.samples
        if len(samples) > cap:
            step = len(samples) / cap
            samples = [samples[int(i * step)] for i in range(cap)]
        now = time.time()
        name_to_idx = {n: i for i, n in enumerate(self.gate_names)}
        for s in samples:
            gi = name_to_idx.get(s.gate)
            if gi is None:
                continue
            dur = max(0.35, min(1.4, (s.latency_ms / 1000.0) * 0.15 + 0.4))
            self._droplets.append(_Droplet(gi, now, dur, s.ok, random.uniform(-1, 1)))
        # trim stale droplets
        self._droplets = [d for d in self._droplets if now - d.birth < d.duration + 0.05]
        if len(self._droplets) > 160:
            self._droplets = self._droplets[-160:]

    # -- drawing --------------------------------------------------------------
    def tick_animation(self):
        """Called every animation frame by the owning view to advance droplets."""
        now = time.time()
        before = len(self._droplets)
        self._droplets = [d for d in self._droplets if now - d.birth < d.duration]
        self.redraw()

    def redraw(self):
        self.delete("all")
        if not self.gate_names:
            self._draw_placeholder()
            return
        w = self.winfo_width() or 900
        n = len(self.gate_names)
        total_w = self._slot_x(n - 1) + MARGIN_LEFT
        self._draw_pipe_backbone(n)
        for i, name in enumerate(self.gate_names):
            self._draw_gate(i, name)
        self._draw_droplets()
        self._draw_pool_split(n)
        self._draw_legend()

    def _draw_placeholder(self):
        w = self.winfo_width() or 900
        h = self.winfo_height() or 260
        self.create_text(w / 2, h / 2, text="Load a server_debug.log to begin simulation",
                          fill=theme.TEXT_DIM, font=theme.FONT_UI)

    def _draw_pipe_backbone(self, n):
        x0 = self._tx(self._slot_x(0) - KNOB_R - 40)
        x1 = self._tx(self._slot_x(n - 1) + KNOB_R + 40)
        y = self._ty(PIPE_Y)
        thick = 14 * self.scale
        self.create_rectangle(x0, y - thick / 2, x1, y + thick / 2,
                               fill=theme.PIPE_COLOR, outline=theme.PIPE_EDGE, width=1)
        # inlet arrow
        self.create_text(x0 - 8, y, text="IN", fill=theme.TEXT_DIM, anchor="e", font=theme.FONT_MONO_SM)

    def _gate_snapshot_for(self, name: str) -> Optional[GateSnapshot]:
        if not self.frame:
            return None
        if name.startswith("concurrency"):
            return None
        return self.frame.gates.get(name)

    def _draw_gate(self, i, name):
        cx, cy = self._tx(self._slot_x(i)), self._ty(PIPE_Y)
        r = KNOB_R * self.scale
        is_derived = name.startswith("concurrency")
        g = self._gate_snapshot_for(name)

        util = None
        action = None
        cooldown = False
        if g:
            util = g.utilisation()
            action = g.last_action
            cooldown = g.cooldown_active
        elif is_derived and self.frame:
            ceil = self.frame.admission_ceiling or 1
            val = self.frame.gate4 or 0
            util = max(0.0, min(1.0, val / ceil)) if ceil else 0.0

        flash_until = self._flash.get(name, 0)
        flashing = time.time() < flash_until

        body_color = theme.KNOB_BODY
        ring_color = theme.action_color(action) if action else theme.HOLD_BLUE
        if flashing:
            ring_color = theme.BAD_RED
        if is_derived:
            ring_color = theme.ACCENT

        # knob body
        self.create_oval(cx - r, cy - r, cx + r, cy + r, fill=body_color,
                          outline=ring_color, width=3)

        # utilisation arc (0 = empty, 2*pi = full loop) drawn as a filled pie-ish arc
        if util is not None:
            extent = -359.9 * util
            self.create_arc(cx - r + 5, cy - r + 5, cx + r - 5, cy + r - 5,
                             start=90, extent=extent, style=tk.PIESLICE,
                             fill=ring_color, outline="")
            self.create_oval(cx - r + 5, cy - r + 5, cx + r - 5, cy + r - 5,
                              outline=theme.PANEL_BG, width=1, fill="")

        # rotating needle to sell the "knob" metaphor
        needle_angle = (util or 0.0) * 300 - 150  # degrees, -150..150 sweep
        rad = math.radians(needle_angle - 90)
        nx = cx + math.cos(rad) * (r - 8)
        ny = cy + math.sin(rad) * (r - 8)
        self.create_line(cx, cy, nx, ny, fill=theme.TEXT, width=2)
        self.create_oval(cx - 3, cy - 3, cx + 3, cy + 3, fill=theme.TEXT, outline="")

        # cooldown badge
        if cooldown:
            self.create_text(cx, cy - r - 12 * self.scale, text="COOLDOWN",
                              fill=theme.BAD_RED, font=theme.FONT_MONO_SM)

        # label + value
        label = name if not is_derived else "gate4"
        self.create_text(cx, cy + r + 14 * self.scale, text=label,
                          fill=theme.TEXT, font=theme.FONT_UI_BOLD)
        val_text = self._value_text(name, g, is_derived)
        self.create_text(cx, cy + r + 30 * self.scale, text=val_text,
                          fill=theme.TEXT_DIM, font=theme.FONT_MONO_SM)

        # pipe segment narrowing/widening visual after this knob, scaled by util
        if i < len(self.gate_names) - 1:
            nx2 = self._tx(self._slot_x(i + 1))
            seg_thick = (6 + 16 * (util or 0.3)) * self.scale
            y = cy
            self.create_line(cx + r, y, nx2 - KNOB_R * self.scale, y,
                              fill=ring_color if flashing else theme.PIPE_EDGE,
                              width=max(1, seg_thick * 0.25))

    def _value_text(self, name, g: Optional[GateSnapshot], is_derived):
        if is_derived and self.frame:
            return f"{self.frame.gate4 if self.frame.gate4 is not None else '-'}"
        if g and g.current_limit is not None:
            return f"{g.current_limit:.2f}"
        return "-"

    def _draw_droplets(self):
        now = time.time()
        y_base = self._ty(PIPE_Y)
        for d in self._droplets:
            if d.gate_index >= len(self.gate_names) - 1:
                continue
            frac = min(1.0, (now - d.birth) / d.duration)
            x0 = self._slot_x(d.gate_index) + KNOB_R
            x1 = self._slot_x(d.gate_index + 1) - KNOB_R
            x = self._tx(x0 + (x1 - x0) * frac)
            y = y_base + d.lane * 5 * self.scale
            color = theme.OK_GREEN if d.ok else theme.BAD_RED
            rad = 4.5 * self.scale
            self.create_oval(x - rad, y - rad * 1.4, x + rad, y + rad * 1.4,
                              fill=color, outline="")

    def _draw_pool_split(self, n):
        """Downstream of gate4, show the small-file pool vs large-payload pool split."""
        if not self.frame:
            return
        cx = self._tx(self._slot_x(n - 1) + KNOB_R + 90)
        cy = self._ty(PIPE_Y)
        top_y = cy - 55 * self.scale
        bot_y = cy + 55 * self.scale

        self.create_line(self._tx(self._slot_x(n - 1)) + KNOB_R * self.scale, cy, cx, cy,
                          fill=theme.PIPE_EDGE, width=3)
        self.create_line(cx, cy, cx + 40 * self.scale, top_y, fill=theme.PIPE_EDGE, width=3)
        self.create_line(cx, cy, cx + 40 * self.scale, bot_y, fill=theme.PIPE_EDGE, width=3)

        small = self.frame.small_share_ceiling
        large_t = self.frame.large_target
        large_ceil = self.frame.large_share_ceiling

        self._pool_box(cx + 40 * self.scale, top_y, "SMALL-FILE POOL",
                        f"gate4={self.frame.gate4}  cap={small}", theme.HOLD_BLUE)
        self._pool_box(cx + 40 * self.scale, bot_y, "LARGE-PAYLOAD POOL",
                        f"target={large_t}  cap={large_ceil}", theme.ACCENT)

    def _pool_box(self, x, y, title, subtitle, color):
        w, h = 150 * self.scale, 44 * self.scale
        self.create_rectangle(x, y - h / 2, x + w, y + h / 2,
                               fill=theme.PANEL_BG_ALT, outline=color, width=2)
        self.create_text(x + w / 2, y - 8 * self.scale, text=title, fill=color,
                          font=theme.FONT_MONO_SM)
        self.create_text(x + w / 2, y + 10 * self.scale, text=subtitle, fill=theme.TEXT,
                          font=theme.FONT_MONO_SM)

    def _draw_legend(self):
        x, y = 10, 10
        items = [("increase (AIMD +5%)", theme.OK_GREEN),
                 ("decrease (AIMD x0.5)", theme.BAD_RED),
                 ("hold / cooldown", theme.HOLD_BLUE),
                 ("sample ok", theme.OK_GREEN),
                 ("sample failed", theme.BAD_RED)]
        for label, color in items:
            self.create_oval(x, y + 4, x + 8, y + 12, fill=color, outline="")
            self.create_text(x + 14, y + 8, text=label, fill=theme.TEXT_DIM,
                              font=theme.FONT_MONO_SM, anchor="w")
            y += 16
