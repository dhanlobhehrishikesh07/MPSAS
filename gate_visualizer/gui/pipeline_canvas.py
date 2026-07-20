"""
gui/pipeline_canvas.py

The centerpiece visualization: gates drawn as pipeline valves/knobs, connected
by pipes, with small animated droplets flowing through to represent chunk
samples (green = ok, red = failed). Pipe thickness and knob rotation reflect
each gate's current_limit relative to its floor/ceiling. Supports zoom
(mouse wheel / buttons) and pan (click-drag).

v2 additions:
  - Real physical valve leaves that swing open/closed with utilisation.
  - Marching-ants "flow" dashes along every pipe segment so the pipe always
    reads as "live", even between droplet spawns.
  - A warning band on the knob ring once utilisation crosses ~80% of
    ceiling, and a hard-red pulse the instant an AIMD DECREASE fires --
    with a floating "x0.5" down-arrow badge that rises and fades.
  - A floating "+5%" up-arrow badge on AIMD INCREASE.
  - Smoother droplet motion (ease-in-out) with a tiny trailing fade tail.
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
WARN_UTIL = 0.80          # utilisation fraction at which the "warning" band appears
OVERLOAD_UTIL = 0.95      # utilisation fraction considered "overload"


def _ease(t: float) -> float:
    """Smooth ease-in-out for droplet travel (cosine easing)."""
    return 0.5 - 0.5 * math.cos(min(1.0, max(0.0, t)) * math.pi)


class _Droplet:
    __slots__ = ("gate_index", "birth", "duration", "ok", "lane")

    def __init__(self, gate_index: int, birth: float, duration: float, ok: bool, lane: float):
        self.gate_index = gate_index
        self.birth = birth
        self.duration = duration
        self.ok = ok
        self.lane = lane  # -1..1 vertical offset within the pipe, for spread


class _Badge:
    """A floating '+5%' / 'x0.5' / 'WARNING' label that rises and fades out."""
    __slots__ = ("gate_name", "text", "color", "birth", "life")

    def __init__(self, gate_name: str, text: str, color: str, life: float = 1.1):
        self.gate_name = gate_name
        self.text = text
        self.color = color
        self.birth = time.time()
        self.life = life

    def age_frac(self) -> float:
        return (time.time() - self.birth) / self.life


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
        self._flash: Dict[str, float] = {}     # gate -> flash-until time (DECREASE flare)
        self._glow: Dict[str, float] = {}       # gate -> glow-until time (INCREASE flare)
        self._badges: List[_Badge] = []
        self._flow_phase = 0.0                  # marching-ants offset, advances every tick_animation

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
        now = time.time()
        for name, g in frame.gates.items():
            if g.last_action == "decrease":
                self._flash[name] = now + 0.7
                self._badges.append(_Badge(name, "AIMD x0.5", theme.BAD_RED, life=1.3))
            elif g.last_action == "increase":
                self._glow[name] = now + 0.5
                self._badges.append(_Badge(name, "AIMD +5%", theme.OK_GREEN, life=1.0))
            util = g.utilisation()
            if util is not None and util >= OVERLOAD_UTIL and g.last_action != "decrease":
                self._badges.append(_Badge(name, "OVERLOAD", theme.BAD_RED, life=0.9))
        # trim badge list so it never grows unbounded
        self._badges = [b for b in self._badges if b.age_frac() < 1.0][-40:]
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
            dur = max(0.45, min(1.6, (s.latency_ms / 1000.0) * 0.15 + 0.55))
            self._droplets.append(_Droplet(gi, now, dur, s.ok, random.uniform(-1, 1)))
        # trim stale droplets
        self._droplets = [d for d in self._droplets if now - d.birth < d.duration + 0.05]
        if len(self._droplets) > 160:
            self._droplets = self._droplets[-160:]

    # -- drawing --------------------------------------------------------------
    def tick_animation(self):
        """Called every animation frame by the owning view to advance droplets/flow."""
        now = time.time()
        self._droplets = [d for d in self._droplets if now - d.birth < d.duration]
        self._badges = [b for b in self._badges if b.age_frac() < 1.0]
        self._flow_phase = (self._flow_phase + 1.6) % 16.0
        self.redraw()

    def redraw(self):
        self.delete("all")
        if not self.gate_names:
            self._draw_placeholder()
            return
        n = len(self.gate_names)
        self._draw_pipe_backbone(n)
        for i, name in enumerate(self.gate_names):
            self._draw_gate(i, name)
        self._draw_droplets()
        self._draw_pool_split(n)
        self._draw_badges()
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

    def _draw_flow_dashes(self, x0, x1, y, thick, color):
        """Marching-ants dashes to sell continuous flow along a pipe segment."""
        dash_len = 10 * self.scale
        gap = 6 * self.scale
        period = dash_len + gap
        start = x0 - (self._flow_phase * self.scale) % period
        x = start
        while x < x1:
            xa = max(x0, x)
            xb = min(x1, x + dash_len)
            if xb > xa:
                self.create_line(xa, y, xb, y, fill=color, width=max(1.0, thick * 0.35))
            x += period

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
        glow_until = self._glow.get(name, 0)
        now = time.time()
        flashing = now < flash_until
        glowing = now < glow_until
        warning = (util is not None and util >= WARN_UTIL and not flashing)
        overload = (util is not None and util >= OVERLOAD_UTIL)

        body_color = theme.KNOB_BODY
        ring_color = theme.action_color(action) if action else theme.HOLD_BLUE
        if warning:
            ring_color = theme.WARN_YELLOW
        if flashing:
            ring_color = theme.BAD_RED
        if is_derived:
            ring_color = theme.ACCENT

        # -- pulsing halo on decrease/overload: expanding, fading ring ---------
        if flashing:
            pulse_t = 1.0 - max(0.0, (flash_until - now) / 0.7)
            pr = r + (10 + 22 * pulse_t) * self.scale
            self.create_oval(cx - pr, cy - pr, cx + pr, cy + pr,
                              outline=theme.BAD_RED, width=max(1, int(3 * (1 - pulse_t))))
        elif glowing:
            pulse_t = 1.0 - max(0.0, (glow_until - now) / 0.5)
            pr = r + (6 + 14 * pulse_t) * self.scale
            self.create_oval(cx - pr, cy - pr, cx + pr, cy + pr,
                              outline=theme.OK_GREEN, width=max(1, int(2 * (1 - pulse_t))))
        elif overload:
            # slow steady breathing halo while sitting at/over the ceiling
            breathe = 0.5 + 0.5 * math.sin(now * 4.0)
            pr = r + (4 + 6 * breathe) * self.scale
            self.create_oval(cx - pr, cy - pr, cx + pr, cy + pr,
                              outline=theme.BAD_RED, width=1)

        # -- physical valve leaves BEHIND the knob body: open angle = util -----
        self._draw_valve_leaves(cx, cy, r, util, ring_color)

        # knob body
        self.create_oval(cx - r, cy - r, cx + r, cy + r, fill=body_color,
                          outline=ring_color, width=3)

        # utilisation arc (0 = empty, most-of-circle = full loop)
        if util is not None:
            extent = -359.9 * util
            self.create_arc(cx - r + 5, cy - r + 5, cx + r - 5, cy + r - 5,
                             start=90, extent=extent, style=tk.PIESLICE,
                             fill=ring_color, outline="")
            self.create_oval(cx - r + 5, cy - r + 5, cx + r - 5, cy + r - 5,
                              outline=theme.PANEL_BG, width=1, fill="")
            # warning band: short yellow tick marks near the WARN_UTIL point
            if not is_derived:
                self._draw_threshold_ticks(cx, cy, r)

        # rotating needle to sell the "knob" metaphor
        needle_angle = (util or 0.0) * 300 - 150  # degrees, -150..150 sweep
        rad = math.radians(needle_angle - 90)
        nx = cx + math.cos(rad) * (r - 8)
        ny = cy + math.sin(rad) * (r - 8)
        self.create_line(cx, cy, nx, ny, fill=theme.TEXT, width=2)
        self.create_oval(cx - 3, cy - 3, cx + 3, cy + 3, fill=theme.TEXT, outline="")

        # cooldown / warning / overload badges above the knob
        tag_y = cy - r - 12 * self.scale
        if cooldown:
            self.create_text(cx, tag_y, text="COOLDOWN", fill=theme.HOLD_BLUE, font=theme.FONT_MONO_SM)
        elif overload:
            self.create_text(cx, tag_y, text="OVERLOAD", fill=theme.BAD_RED, font=theme.FONT_MONO_SM)
        elif warning:
            self.create_text(cx, tag_y, text="WARNING", fill=theme.WARN_YELLOW, font=theme.FONT_MONO_SM)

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
            x0, x1 = cx + r, nx2 - KNOB_R * self.scale
            base_color = ring_color if flashing else theme.PIPE_EDGE
            self.create_line(x0, y, x1, y, fill=base_color, width=max(1, seg_thick * 0.25))
            # marching-ants flow dashes overlaid, brighter, to show live movement
            flow_color = theme.ACCENT if not flashing else theme.BAD_RED
            self._draw_flow_dashes(x0, x1, y, seg_thick, flow_color)

    def _draw_valve_leaves(self, cx, cy, r, util, color):
        """Two butterfly-valve leaves that visually rotate open/closed with util.
        util=1.0 -> leaves lie flat along the pipe (fully open, thin sliver).
        util=0.0 -> leaves stand perpendicular to the pipe (fully closed)."""
        u = 0.15 if util is None else util
        angle = math.radians(90 * (1.0 - u))   # 90deg=closed .. 0deg=open
        leaf_len = r - 6
        for sign in (1, -1):
            dx = math.cos(angle) * leaf_len * sign
            dy = math.sin(angle) * leaf_len
            self.create_line(cx, cy, cx + dx, cy + dy, fill=color, width=max(2, int(4 * self.scale)))

    def _draw_threshold_ticks(self, cx, cy, r):
        """Small yellow tick marks on the ring at the WARN_UTIL boundary."""
        ang = 90 - 359.9 * WARN_UTIL
        rad = math.radians(ang)
        x0 = cx + math.cos(rad) * (r - 10)
        y0 = cy - math.sin(rad) * (r - 10)
        x1 = cx + math.cos(rad) * (r + 4)
        y1 = cy - math.sin(rad) * (r + 4)
        self.create_line(x0, y0, x1, y1, fill=theme.WARN_YELLOW, width=2)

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
            raw_frac = min(1.0, (now - d.birth) / d.duration)
            frac = _ease(raw_frac)
            x0 = self._slot_x(d.gate_index) + KNOB_R
            x1 = self._slot_x(d.gate_index + 1) - KNOB_R
            x = self._tx(x0 + (x1 - x0) * frac)
            y = y_base + d.lane * 5 * self.scale
            color = theme.OK_GREEN if d.ok else theme.BAD_RED
            rad = 4.5 * self.scale
            # short fading trail behind the droplet to read as "flowing water"
            trail_frac = max(0.0, raw_frac - 0.06)
            tx = self._tx(x0 + (x1 - x0) * _ease(trail_frac))
            self.create_line(tx, y, x, y, fill=color, width=max(1, rad), stipple="gray50")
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

    def _draw_badges(self):
        """Floating '+5%' / 'x0.5' / 'OVERLOAD' labels that rise and fade above
        the gate that just triggered them."""
        name_to_idx = {n: i for i, n in enumerate(self.gate_names)}
        for b in self._badges:
            gi = name_to_idx.get(b.gate_name)
            if gi is None:
                continue
            t = max(0.0, min(1.0, b.age_frac()))
            cx = self._tx(self._slot_x(gi))
            cy = self._ty(PIPE_Y) - (KNOB_R + 26 + 30 * t) * self.scale
            alpha_stipple = "gray50" if t > 0.55 else ""
            self.create_text(cx, cy, text=b.text, fill=b.color,
                              font=theme.FONT_UI_BOLD, stipple=alpha_stipple)

    def _draw_legend(self):
        x, y = 10, 10
        items = [("increase (AIMD +5%, additive)", theme.OK_GREEN),
                 ("decrease (AIMD x0.5, multiplicative)", theme.BAD_RED),
                 ("hold / cooldown", theme.HOLD_BLUE),
                 ("warning (>=80% ceiling)", theme.WARN_YELLOW),
                 ("sample ok / sample failed", theme.OK_GREEN)]
        for label, color in items:
            self.create_oval(x, y + 4, x + 8, y + 12, fill=color, outline="")
            self.create_text(x + 14, y + 8, text=label, fill=theme.TEXT_DIM,
                              font=theme.FONT_MONO_SM, anchor="w")
            y += 16
