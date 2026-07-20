"""
gui/combined_pipeline_canvas.py

The "Full Pipeline" view: shows the whole store-and-forward cycle in one
picture --

    [ SENDER gates/pipeline ] --> (( Firebase ))  --\
                                                       >--> [ RECEIVER gates/pipeline ]
    [ SENDER gates/pipeline ] --> (( Drive ))     --/

Both the sender side and the receiver side are drawn as compact mini
pipelines (reusing the same knob/valve/droplet visual language as
PipelineCanvas, at a smaller scale), connected through two cloud-storage
nodes (Firebase and Drive) that the sender fans out to and the receiver
reads back from. Droplets spawned on the sender side travel all the way
across: sender gate -> storage node -> receiver gate, so the full
send -> store -> receive cycle reads as one continuous animated flow
rather than two disconnected halves.

This canvas is fed independently from the Sender tab's and Receiver tab's
own SimEngine, so it works whether one or both logs are loaded -- whichever
side has no log loaded is drawn greyed-out with a "no data" placeholder
lane, and the other side still animates normally.
"""

from __future__ import annotations

import math
import random
import time
import tkinter as tk
from typing import List, Optional

from . import theme
from core.models import TickFrame

ROW_SENDER_Y = 90
ROW_RECEIVER_Y = 330
NODE_R = 26
GATE_SPACING = 150
MARGIN_LEFT = 110
CLOUD_X_FRAC = 0.5   # storage nodes sit at this fraction of canvas width


class _FlowDot:
    __slots__ = ("birth", "duration", "ok", "path", "lane")

    def __init__(self, birth, duration, ok, path, lane):
        self.birth = birth
        self.duration = duration
        self.ok = ok
        self.path = path   # list of (x, y) waypoints
        self.lane = lane


def _ease(t):
    t = max(0.0, min(1.0, t))
    return 0.5 - 0.5 * math.cos(t * math.pi)


def _point_on_path(path, frac):
    """Given a polyline path and a 0..1 fraction, return interpolated (x,y)."""
    if len(path) == 1:
        return path[0]
    seg_count = len(path) - 1
    pos = frac * seg_count
    idx = min(seg_count - 1, int(pos))
    local = pos - idx
    x0, y0 = path[idx]
    x1, y1 = path[idx + 1]
    return (x0 + (x1 - x0) * local, y0 + (y1 - y0) * local)


class CombinedPipelineCanvas(tk.Canvas):
    """Full-cycle: sender mini-pipeline -> Firebase/Drive -> receiver mini-pipeline."""

    def __init__(self, master, **kw):
        super().__init__(master, bg=theme.BG, highlightthickness=0, **kw)
        self.sender_names: List[str] = []
        self.receiver_names: List[str] = []
        self.sender_frame: Optional[TickFrame] = None
        self.receiver_frame: Optional[TickFrame] = None
        self.sender_loaded = False
        self.receiver_loaded = False

        self._flow_phase = 0.0
        self._dots: List[_FlowDot] = []
        self._flash: dict = {}   # ("sender"/"receiver", gate) -> flash-until
        self._cloud_pulse = {"firebase": 0.0, "drive": 0.0}

        self.bind("<Configure>", lambda e: self.redraw())

    # -- public API ---------------------------------------------------------
    def set_gate_names(self, sender_names, receiver_names):
        self.sender_names = list(sender_names)
        self.receiver_names = list(receiver_names)

    def set_frames(self, sender_frame, receiver_frame, sender_loaded, receiver_loaded):
        self.sender_frame = sender_frame
        self.receiver_frame = receiver_frame
        self.sender_loaded = sender_loaded
        self.receiver_loaded = receiver_loaded
        now = time.time()

        if sender_frame:
            for name, g in sender_frame.gates.items():
                if g.last_action == "decrease":
                    self._flash[("sender", name)] = now + 0.6
            self._spawn_from_sender(sender_frame)
        if receiver_frame:
            for name, g in receiver_frame.gates.items():
                if g.last_action == "decrease":
                    self._flash[("receiver", name)] = now + 0.6

    def tick_animation(self):
        now = time.time()
        self._dots = [d for d in self._dots if now - d.birth < d.duration]
        self._flow_phase = (self._flow_phase + 1.4) % 16.0
        self.redraw()

    # -- geometry helpers -----------------------------------------------------
    def _canvas_w(self):
        return max(self.winfo_width(), 900)

    def _sender_slot_x(self, i, n):
        w = self._canvas_w()
        usable = w * CLOUD_X_FRAC - MARGIN_LEFT - 60
        if n <= 1:
            return MARGIN_LEFT
        return MARGIN_LEFT + (usable) * (i / max(1, n - 1))

    def _receiver_slot_x(self, i, n):
        w = self._canvas_w()
        start = w * CLOUD_X_FRAC + 130
        usable = w - 60 - start
        if n <= 1:
            return start
        return start + usable * (i / max(1, n - 1))

    def _cloud_xy(self, which):
        w = self._canvas_w()
        cx = w * CLOUD_X_FRAC
        if which == "firebase":
            return cx, (ROW_SENDER_Y + ROW_RECEIVER_Y) / 2 - 46
        return cx, (ROW_SENDER_Y + ROW_RECEIVER_Y) / 2 + 46

    # -- droplet spawning across the whole route -------------------------------
    def _spawn_from_sender(self, frame: TickFrame):
        if not frame.samples or not self.sender_names:
            return
        cap = 10
        samples = frame.samples
        if len(samples) > cap:
            step = len(samples) / cap
            samples = [samples[int(i * step)] for i in range(cap)]
        now = time.time()
        name_to_idx = {n: i for i, n in enumerate(self.sender_names)}
        n_sender = len(self.sender_names)
        n_receiver = max(1, len(self.receiver_names))
        for s in samples:
            gi = name_to_idx.get(s.gate)
            if gi is None:
                gi = n_sender - 1
            which_cloud = "firebase" if random.random() < 0.6 else "drive"
            sx = self._sender_slot_x(gi, n_sender)
            sy = ROW_SENDER_Y
            cx, cy = self._cloud_xy(which_cloud)
            rx = self._receiver_slot_x(min(gi, n_receiver - 1), n_receiver)
            ry = ROW_RECEIVER_Y
            path = [(sx, sy), (cx, cy), (rx, ry)]
            dur = 2.2 + random.uniform(-0.3, 0.4)
            self._dots.append(_FlowDot(now, dur, s.ok, path, random.uniform(-1, 1)))
            self._cloud_pulse[which_cloud] = now + 0.5
        if len(self._dots) > 90:
            self._dots = self._dots[-90:]

    # -- drawing ----------------------------------------------------------------
    def redraw(self):
        self.delete("all")
        w = self._canvas_w()
        h = max(self.winfo_height(), 420)

        self.create_text(w / 2, 18, text="FULL CYCLE -- Sender pipeline -> cloud storage -> Receiver pipeline",
                          fill=theme.TEXT, font=theme.FONT_TITLE)

        self._draw_row("sender", self.sender_names, self.sender_frame, ROW_SENDER_Y, self.sender_loaded)
        self._draw_row("receiver", self.receiver_names, self.receiver_frame, ROW_RECEIVER_Y, self.receiver_loaded)
        self._draw_clouds()
        self._draw_connectors()
        self._draw_dots()
        self._draw_section_labels(h)

    def _draw_section_labels(self, h):
        w = self._canvas_w()
        self.create_rectangle(4, 40, w * CLOUD_X_FRAC - 70, h - 6, outline=theme.GRID, dash=(3, 3))
        self.create_text(12, 46, text="SENDER PIPELINE", fill=theme.ACCENT, font=theme.FONT_MONO_SM, anchor="nw")
        self.create_rectangle(w * CLOUD_X_FRAC + 70, 40, w - 4, h - 6, outline=theme.GRID, dash=(3, 3))
        self.create_text(w - 12, 46, text="RECEIVER PIPELINE", fill=theme.ACCENT, font=theme.FONT_MONO_SM, anchor="ne")

    def _draw_row(self, side, names, frame, y, loaded):
        if not names:
            self.create_text(MARGIN_LEFT if side == "sender" else self._canvas_w() - MARGIN_LEFT, y,
                              text=f"({side} log not loaded)", fill=theme.TEXT_DIM,
                              font=theme.FONT_MONO_SM)
            return
        n = len(names)
        slot_x = self._sender_slot_x if side == "sender" else self._receiver_slot_x
        # backbone pipe for this row
        x0 = slot_x(0, n) - NODE_R - 20
        x1 = slot_x(n - 1, n) + NODE_R + 20
        self.create_rectangle(x0, y - 6, x1, y + 6, fill=theme.PIPE_COLOR, outline=theme.PIPE_EDGE)

        for i, name in enumerate(names):
            cx = slot_x(i, n)
            g = frame.gates.get(name) if frame else None
            util = g.utilisation() if g else None
            action = g.last_action if g else None
            flashing = time.time() < self._flash.get((side, name), 0)
            color = theme.action_color(action) if action else theme.HOLD_BLUE
            if flashing:
                color = theme.BAD_RED
            if not loaded:
                color = theme.TEXT_DIM

            r = NODE_R
            self.create_oval(cx - r, y - r, cx + r, y + r, fill=theme.KNOB_BODY, outline=color, width=3)
            if util is not None:
                extent = -359.9 * util
                self.create_arc(cx - r + 4, y - r + 4, cx + r - 4, y + r - 4, start=90,
                                 extent=extent, style=tk.PIESLICE, fill=color, outline="")
            label = name if not name.startswith("concurrency") else "gate4"
            self.create_text(cx, y + r + 12, text=label, fill=theme.TEXT, font=theme.FONT_MONO_SM)
            if g and g.current_limit is not None:
                self.create_text(cx, y + r + 26, text=f"{g.current_limit:.2f}", fill=theme.TEXT_DIM,
                                  font=theme.FONT_MONO_SM)

    def _draw_clouds(self):
        now = time.time()
        for which, label in (("firebase", "FIREBASE"), ("drive", "DRIVE")):
            cx, cy = self._cloud_xy(which)
            pulse_until = self._cloud_pulse.get(which, 0)
            active = now < pulse_until
            color = theme.ACCENT if active else theme.PIPE_EDGE
            r = 34 if active else 30
            # simple cloud shape via overlapping ovals
            for dx, dy, rr in ((-14, 4, 16), (14, 4, 16), (0, -6, 20), (0, 8, 22)):
                self.create_oval(cx + dx - rr, cy + dy - rr, cx + dx + rr, cy + dy + rr,
                                  fill=theme.PANEL_BG_ALT, outline=color, width=2)
            self.create_text(cx, cy, text=label, fill=color, font=theme.FONT_UI_BOLD)

    def _draw_connectors(self):
        """Static guide lines from sender/receiver rows toward the two cloud nodes."""
        w = self._canvas_w()
        n_s = max(1, len(self.sender_names))
        n_r = max(1, len(self.receiver_names))
        last_sx = self._sender_slot_x(n_s - 1, n_s) if self.sender_names else MARGIN_LEFT
        first_rx = self._receiver_slot_x(0, n_r) if self.receiver_names else w - MARGIN_LEFT
        for which in ("firebase", "drive"):
            cx, cy = self._cloud_xy(which)
            self.create_line(last_sx + NODE_R + 10, ROW_SENDER_Y, cx, cy,
                              fill=theme.PIPE_EDGE, dash=(4, 3))
            self.create_line(cx, cy, first_rx - NODE_R - 10, ROW_RECEIVER_Y,
                              fill=theme.PIPE_EDGE, dash=(4, 3))

    def _draw_dots(self):
        now = time.time()
        for d in self._dots:
            raw = min(1.0, (now - d.birth) / d.duration)
            frac = _ease(raw)
            x, y = _point_on_path(d.path, frac)
            y += d.lane * 4
            color = theme.OK_GREEN if d.ok else theme.BAD_RED
            rad = 4.5
            self.create_oval(x - rad, y - rad * 1.3, x + rad, y + rad * 1.3, fill=color, outline="")
