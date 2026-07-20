"""
gui/chart_canvas.py

A dependency-free line-chart widget (pure Canvas drawing) that plots
files-per-hour and MB/s across the whole run, with the baseline threshold
line and a moving playhead synced to the current tick.
"""

from __future__ import annotations

import tkinter as tk
from typing import List, Optional

from . import theme
from core.models import ParsedRun


class ChartCanvas(tk.Canvas):
    def __init__(self, master, **kw):
        kw.setdefault("height", 160)
        super().__init__(master, bg=theme.PANEL_BG, highlightthickness=0, **kw)
        self.run: Optional[ParsedRun] = None
        self.baseline_fph: Optional[float] = None
        self.playhead_frac = 0.0
        self.show_mbps = True
        self.bind("<Configure>", lambda e: self.redraw())

    def set_run(self, run: ParsedRun, baseline_fph):
        self.run = run
        self.baseline_fph = baseline_fph
        self.redraw()

    def set_playhead(self, frac: float):
        self.playhead_frac = frac
        self.redraw()

    def redraw(self):
        self.delete("all")
        w = self.winfo_width() or 800
        h = self.winfo_height() or 160
        pad_l, pad_r, pad_t, pad_b = 55, 55, 14, 20

        self.create_text(8, 8, anchor="nw", text="files/hour (green)  &  MB/s (orange)",
                          fill=theme.TEXT_DIM, font=theme.FONT_MONO_SM)

        if not self.run or not self.run.ticks:
            self.create_text(w / 2, h / 2, text="(no tick data yet)", fill=theme.TEXT_DIM,
                              font=theme.FONT_UI)
            return

        ticks = self.run.ticks
        fph_vals = [t.fph for t in ticks]
        mbps_vals = [t.mbps for t in ticks]
        max_fph = max(fph_vals + [self.baseline_fph or 0, 1])
        max_mbps = max(mbps_vals + [1])

        plot_w = w - pad_l - pad_r
        plot_h = h - pad_t - pad_b
        n = len(ticks)

        def x_at(i):
            return pad_l + (plot_w * i / max(1, n - 1))

        def y_fph(v):
            return pad_t + plot_h * (1 - v / max_fph)

        def y_mbps(v):
            return pad_t + plot_h * (1 - v / max_mbps)

        # gridlines
        for frac in (0, 0.25, 0.5, 0.75, 1.0):
            y = pad_t + plot_h * frac
            self.create_line(pad_l, y, w - pad_r, y, fill=theme.GRID)
            self.create_text(pad_l - 6, y, text=f"{max_fph * (1 - frac):.0f}", anchor="e",
                              fill=theme.TEXT_DIM, font=theme.FONT_MONO_SM)

        # baseline threshold
        if self.baseline_fph:
            by = y_fph(self.baseline_fph)
            self.create_line(pad_l, by, w - pad_r, by, fill=theme.WARN_YELLOW, dash=(4, 3))
            self.create_text(w - pad_r + 4, by, text=f"floor {self.baseline_fph:.0f}",
                              anchor="w", fill=theme.WARN_YELLOW, font=theme.FONT_MONO_SM)

        # fph line
        pts = []
        for i, v in enumerate(fph_vals):
            pts.extend([x_at(i), y_fph(v)])
        if len(pts) >= 4:
            self.create_line(*pts, fill=theme.OK_GREEN, width=2, smooth=True)

        # mbps line (secondary axis, scaled independently)
        if self.show_mbps:
            pts2 = []
            for i, v in enumerate(mbps_vals):
                pts2.extend([x_at(i), y_mbps(v)])
            if len(pts2) >= 4:
                self.create_line(*pts2, fill=theme.gate_color(1), width=2, smooth=True)
            self.create_text(w - pad_r + 4, pad_t, text=f"{max_mbps:.1f} MB/s",
                              anchor="w", fill=theme.gate_color(1), font=theme.FONT_MONO_SM)

        # playhead
        px = pad_l + plot_w * self.playhead_frac
        self.create_line(px, pad_t, px, h - pad_b, fill=theme.ACCENT, width=2)
        self.create_polygon(px - 5, pad_t, px + 5, pad_t, px, pad_t + 8, fill=theme.ACCENT)

        # x axis ticks (time)
        if self.run.start_ts is not None and self.run.end_ts is not None:
            dur = self.run.end_ts - self.run.start_ts
            for frac in (0, 0.5, 1.0):
                x = pad_l + plot_w * frac
                secs = dur * frac
                self.create_text(x, h - pad_b + 10, text=f"{secs / 60:.1f}m", fill=theme.TEXT_DIM,
                                  font=theme.FONT_MONO_SM)
