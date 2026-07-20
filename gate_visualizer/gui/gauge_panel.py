"""
gui/gauge_panel.py

A row of circular gauges, one per gate, plus a summary gauge cluster for the
tick-level derived numbers (gate4, requested/granted, admission ceiling,
small/large share ceilings, large_target). Each gauge is a small Canvas with
a hand-drawn arc dial -- no external plotting library needed.
"""

from __future__ import annotations

import math
import tkinter as tk
from typing import Optional

from . import theme
from core.models import GateSnapshot, TickFrame


class _Dial(tk.Canvas):
    def __init__(self, master, title, unit="", size=118, **kw):
        super().__init__(master, width=size, height=size + 34, bg=theme.PANEL_BG,
                          highlightthickness=0, **kw)
        self.title = title
        self.unit = unit
        self.size = size
        self.value = None
        self.vmin = 0.0
        self.vmax = 1.0
        self.color = theme.HOLD_BLUE
        self.subtext = ""
        self.redraw()

    def set(self, value, vmin, vmax, color, subtext=""):
        self.value = value
        self.vmin = vmin
        self.vmax = max(vmax, vmin + 1e-9)
        self.color = color
        self.subtext = subtext
        self.redraw()

    def redraw(self):
        self.delete("all")
        s = self.size
        cx, cy, r = s / 2, s / 2, s / 2 - 10
        start_angle = 220
        sweep = -260  # degrees, clockwise sweep from start_angle

        self.create_arc(cx - r, cy - r, cx + r, cy + r, start=start_angle, extent=sweep,
                         style=tk.ARC, outline=theme.GRID, width=9)

        if self.value is not None:
            frac = max(0.0, min(1.0, (self.value - self.vmin) / (self.vmax - self.vmin)))
            self.create_arc(cx - r, cy - r, cx + r, cy + r, start=start_angle, extent=sweep * frac,
                             style=tk.ARC, outline=self.color, width=9)
            needle_deg = start_angle + sweep * frac
            rad = math.radians(needle_deg)
            nx = cx + math.cos(rad) * (r - 4)
            ny = cy - math.sin(rad) * (r - 4)
            self.create_line(cx, cy, nx, ny, fill=theme.TEXT, width=2)

        val_txt = "-" if self.value is None else (
            f"{self.value:.1f}" if isinstance(self.value, float) else str(self.value))
        self.create_text(cx, cy - 4, text=val_txt, fill=theme.TEXT, font=theme.FONT_GAUGE)
        self.create_text(cx, cy + 14, text=self.unit, fill=theme.TEXT_DIM, font=theme.FONT_GAUGE_SM)
        self.create_text(cx, s + 4, text=self.title, fill=theme.TEXT, font=theme.FONT_MONO_SM)
        self.create_text(cx, s + 18, text=self.subtext, fill=theme.TEXT_DIM, font=theme.FONT_GAUGE_SM)


class GateGaugeCluster(tk.Frame):
    """One column of gauges (limit, p95 latency, window fill) for a single gate."""

    def __init__(self, master, gate_name, color, **kw):
        super().__init__(master, bg=theme.PANEL_BG, **kw)
        self.gate_name = gate_name
        header = tk.Label(self, text=gate_name, bg=theme.PANEL_BG, fg=color, font=theme.FONT_TITLE)
        header.pack(pady=(4, 0))

        row = tk.Frame(self, bg=theme.PANEL_BG)
        row.pack()
        self.limit_dial = _Dial(row, "current_limit", "")
        self.limit_dial.pack(side="left", padx=4)
        self.p95_dial = _Dial(row, "p95 latency", "ms")
        self.p95_dial.pack(side="left", padx=4)
        self.window_dial = _Dial(row, "window fill", "")
        self.window_dial.pack(side="left", padx=4)

        self.info = tk.Label(self, text="", bg=theme.PANEL_BG, fg=theme.TEXT_DIM,
                              font=theme.FONT_MONO_SM, justify="left")
        self.info.pack(pady=(2, 6))

    def update_from(self, g: Optional[GateSnapshot]):
        if g is None:
            self.limit_dial.set(None, 0, 1, theme.TEXT_DIM)
            self.p95_dial.set(None, 0, 1, theme.TEXT_DIM)
            self.window_dial.set(None, 0, 1, theme.TEXT_DIM)
            self.info.config(text="(no data yet)")
            return
        color = theme.action_color(g.last_action)
        ceiling = g.safety_ceiling or (g.current_limit or 1) * 1.5
        floor = g.floor or 0
        self.limit_dial.set(g.current_limit, floor, ceiling, color,
                             subtext=f"floor {floor:.2f} / ceil {ceiling:.2f}")

        p95 = g.p95_latency_ms
        if p95 is None and g.blended_p95_seconds is not None:
            p95 = g.blended_p95_seconds * 1000.0
        thresh = g.latency_threshold_ms or 5000.0
        p95_color = theme.BAD_RED if (p95 or 0) > thresh else theme.OK_GREEN
        self.p95_dial.set(p95, 0, max(thresh * 1.4, 1), p95_color,
                           subtext=f"threshold {thresh:.0f}ms")

        wsize = g.window_size or 20
        self.window_dial.set(g.window_filled, 0, wsize, theme.ACCENT,
                              subtext=f"{g.window_filled}/{wsize} samples")

        cooldown = "COOLDOWN ACTIVE" if g.cooldown_active else "no cooldown"
        self.info.config(
            text=(f"action: {g.last_action or '-'}   {cooldown}\n"
                  f"failures(window): {g.failures_in_window}   samples_seen: {g.samples_seen}\n"
                  f"ewma_p95: {('%.3fs' % g.ewma_p95_seconds) if g.ewma_p95_seconds is not None else '-'}"
                  f"   bootstrap_p95: {('%.3fs' % g.bootstrap_p95_seconds) if g.bootstrap_p95_seconds is not None else '-'}"
                  f"   blended_p95: {('%.3fs' % g.blended_p95_seconds) if g.blended_p95_seconds is not None else '-'}")
        )


class SummaryGaugeCluster(tk.Frame):
    """Tick-level derived numbers: gate4, requested/granted, ceilings, large_target."""

    def __init__(self, master, **kw):
        super().__init__(master, bg=theme.PANEL_BG, **kw)
        tk.Label(self, text="Tick-level derived state", bg=theme.PANEL_BG, fg=theme.ACCENT,
                 font=theme.FONT_TITLE).pack(pady=(4, 0))
        row = tk.Frame(self, bg=theme.PANEL_BG)
        row.pack()
        self.gate4_dial = _Dial(row, "gate4 (final)", "")
        self.gate4_dial.pack(side="left", padx=4)
        self.granted_dial = _Dial(row, "fleet granted", "")
        self.granted_dial.pack(side="left", padx=4)
        self.large_dial = _Dial(row, "large_target", "")
        self.large_dial.pack(side="left", padx=4)
        self.fph_dial = _Dial(row, "files/hr (fph)", "")
        self.fph_dial.pack(side="left", padx=4)
        self.mbps_dial = _Dial(row, "MB/s", "")
        self.mbps_dial.pack(side="left", padx=4)

        self.info = tk.Label(self, text="", bg=theme.PANEL_BG, fg=theme.TEXT_DIM,
                              font=theme.FONT_MONO_SM, justify="left")
        self.info.pack(pady=(2, 6))

    def update_from(self, frame: Optional[TickFrame], baseline_fph: Optional[float]):
        if frame is None:
            for d in (self.gate4_dial, self.granted_dial, self.large_dial, self.fph_dial, self.mbps_dial):
                d.set(None, 0, 1, theme.TEXT_DIM)
            self.info.config(text="(no data yet)")
            return

        small_ceil = frame.small_share_ceiling or 1
        self.gate4_dial.set(frame.gate4, 0, small_ceil, theme.ACCENT,
                             subtext=f"cap {small_ceil}")
        req = frame.requested or 0
        self.granted_dial.set(frame.granted, 0, max(req, frame.granted or 1, 1), theme.HOLD_BLUE,
                               subtext=f"requested {req}")
        large_ceil = frame.large_share_ceiling or 1
        self.large_dial.set(frame.large_target, 0, large_ceil, theme.gate_color(2),
                             subtext=f"cap {large_ceil}")

        base = baseline_fph or 9000.0
        fph_color = theme.OK_GREEN if frame.fph >= base else theme.BAD_RED
        self.fph_dial.set(frame.fph, 0, max(base * 1.3, frame.fph * 1.1, 1), fph_color,
                           subtext=f"baseline {base:.0f}")
        self.mbps_dial.set(frame.mbps, 0, max(frame.mbps * 1.3, 1), theme.gate_color(4),
                            subtext=frame.baseline_mode or "")

        cd = "FLEET COOLDOWN" if frame.cooldown_active else "no cooldown"
        hp = "  [headroom probe this tick]" if frame.headroom_probe else ""
        self.info.config(
            text=(f"tick {frame.tick}   local_derived={frame.local_derived}   {cd}{hp}\n"
                  f"admission_ceiling={frame.admission_ceiling}   "
                  f"small_share_ceiling={frame.small_share_ceiling}   "
                  f"large_share_ceiling={frame.large_share_ceiling}\n"
                  f"avg_chunks/file={frame.avg_chunks_per_file:.2f}   "
                  f"tick_duration={frame.duration_s}s   bdp_lanes={frame.bdp_lanes}")
        )


class GaugePanel(tk.Frame):
    """Horizontal-scrolling strip of GateGaugeCluster + one SummaryGaugeCluster."""

    def __init__(self, master, **kw):
        super().__init__(master, bg=theme.PANEL_BG, **kw)
        self.canvas = tk.Canvas(self, bg=theme.PANEL_BG, highlightthickness=0, height=250)
        hbar = tk.Scrollbar(self, orient="horizontal", command=self.canvas.xview)
        self.canvas.configure(xscrollcommand=hbar.set)
        self.canvas.pack(side="top", fill="x", expand=True)
        hbar.pack(side="bottom", fill="x")

        self.inner = tk.Frame(self.canvas, bg=theme.PANEL_BG)
        self._win = self.canvas.create_window((0, 0), window=self.inner, anchor="nw")
        self.inner.bind("<Configure>", lambda e: self.canvas.configure(scrollregion=self.canvas.bbox("all")))

        self.summary = SummaryGaugeCluster(self.inner)
        self.summary.pack(side="left", padx=8, pady=4)
        sep = tk.Frame(self.inner, bg=theme.GRID, width=2)
        sep.pack(side="left", fill="y", pady=10)

        self.gate_clusters = {}

    def set_gate_names(self, names):
        for w in list(self.gate_clusters.values()):
            w.destroy()
        self.gate_clusters = {}
        for i, name in enumerate(names):
            if name in ("api_quota", "concurrency"):
                continue
            cluster = GateGaugeCluster(self.inner, name, theme.gate_color(i))
            cluster.pack(side="left", padx=8, pady=4)
            self.gate_clusters[name] = cluster

    def update_from(self, frame: Optional[TickFrame], baseline_fph):
        self.summary.update_from(frame, baseline_fph)
        if frame is None:
            for c in self.gate_clusters.values():
                c.update_from(None)
            return
        for name, c in self.gate_clusters.items():
            c.update_from(frame.gates.get(name))
