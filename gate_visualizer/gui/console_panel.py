"""
gui/console_panel.py

A scrolling, color-coded text console that shows the notable events (gate
decreases/increases, probes, warnings, calibration, breaches) as the
playhead passes them -- like a live tail of the interesting parts of the
log, synced to simulated time instead of wall-clock time.
"""

from __future__ import annotations

import tkinter as tk
from typing import List, Optional

from . import theme
from core.models import LogEvent, ParsedRun

KIND_COLOR = {
    "decrease": theme.BAD_RED,
    "warning": theme.WARN_YELLOW,
    "breach": theme.BAD_RED,
    "error": theme.BAD_RED,
    "headroom_probe": theme.ACCENT,
    "keepalive_probe": theme.HOLD_BLUE,
    "calibration_done": theme.OK_GREEN,
    "fleet_cooldown_hold": theme.WARN_YELLOW,
    "gate_construct": theme.TEXT_DIM,
    "gate_bootstrap": theme.TEXT_DIM,
    "fleet_lease": theme.TEXT_DIM,
    "fleet_heartbeat": theme.TEXT_DIM,
}

KIND_LABEL = {
    "decrease": "DECREASE",
    "warning": "WARN",
    "breach": "BREACH",
    "error": "ERROR",
    "headroom_probe": "HEADROOM",
    "keepalive_probe": "KEEPALIVE",
    "calibration_done": "CALIBRATION",
    "fleet_cooldown_hold": "COOLDOWN",
    "gate_construct": "INIT",
    "gate_bootstrap": "SEED",
    "fleet_lease": "LEASE",
    "fleet_heartbeat": "HEARTBEAT",
}


class EventConsole(tk.Frame):
    def __init__(self, master, **kw):
        super().__init__(master, bg=theme.PANEL_BG, **kw)
        header = tk.Frame(self, bg=theme.PANEL_BG)
        header.pack(fill="x")
        tk.Label(header, text="Event console", bg=theme.PANEL_BG, fg=theme.ACCENT,
                 font=theme.FONT_TITLE).pack(side="left", padx=6, pady=4)

        self.filter_var = tk.StringVar(value="all")
        filters = ["all", "decrease", "warning/breach", "probes", "calibration"]
        self.filter_menu = tk.OptionMenu(header, self.filter_var, *filters,
                                          command=lambda _e: self.render())
        self.filter_menu.config(bg=theme.PANEL_BG_ALT, fg=theme.TEXT, highlightthickness=0)
        self.filter_menu.pack(side="right", padx=6)

        body = tk.Frame(self, bg=theme.PANEL_BG)
        body.pack(fill="both", expand=True)
        self.text = tk.Text(body, bg="#0b1019", fg=theme.TEXT, insertbackground=theme.TEXT,
                             font=theme.FONT_MONO_SM, wrap="none", height=12, state="disabled",
                             borderwidth=0)
        vbar = tk.Scrollbar(body, command=self.text.yview)
        self.text.configure(yscrollcommand=vbar.set)
        self.text.pack(side="left", fill="both", expand=True)
        vbar.pack(side="right", fill="y")

        for kind, color in KIND_COLOR.items():
            self.text.tag_configure(kind, foreground=color)
        self.text.tag_configure("ts", foreground=theme.TEXT_DIM)

        self.events: List[LogEvent] = []
        self._shown_count = 0
        self.autoscroll = True

    def set_run(self, run: ParsedRun):
        self.events = run.events
        self._shown_count = 0
        self.text.configure(state="normal")
        self.text.delete("1.0", "end")
        self.text.configure(state="disabled")

    def _matches_filter(self, kind: str) -> bool:
        f = self.filter_var.get()
        if f == "all":
            return True
        if f == "decrease":
            return kind == "decrease"
        if f == "warning/breach":
            return kind in ("warning", "breach", "error", "fleet_cooldown_hold")
        if f == "probes":
            return kind in ("headroom_probe", "keepalive_probe")
        if f == "calibration":
            return kind in ("calibration_done", "gate_construct", "gate_bootstrap")
        return True

    def render(self):
        """Full re-render honoring the current filter, up to _shown_count events."""
        self.text.configure(state="normal")
        self.text.delete("1.0", "end")
        for ev in self.events[: self._shown_count]:
            self._append_line(ev)
        self.text.configure(state="disabled")
        if self.autoscroll:
            self.text.see("end")

    def _append_line(self, ev: LogEvent):
        if not self._matches_filter(ev.kind):
            return
        label = KIND_LABEL.get(ev.kind, ev.kind.upper())
        gate_tag = f"[{ev.gate}] " if ev.gate else ""
        line = f"{ev.ts_str}  {label:<11} {gate_tag}{ev.message}\n"
        self.text.insert("end", ev.ts_str, "ts")
        self.text.insert("end", f"  {label:<11} {gate_tag}{ev.message}\n", ev.kind)

    def advance_to(self, sim_time_abs: float):
        """Reveal any events up through sim_time_abs (absolute epoch seconds)."""
        changed = False
        while self._shown_count < len(self.events) and self.events[self._shown_count].ts <= sim_time_abs:
            ev = self.events[self._shown_count]
            self._shown_count += 1
            if self._matches_filter(ev.kind):
                self.text.configure(state="normal")
                self._append_line(ev)
                self.text.configure(state="disabled")
                changed = True
        if changed and self.autoscroll:
            self.text.see("end")

    def reset(self):
        self._shown_count = 0
        self.text.configure(state="normal")
        self.text.delete("1.0", "end")
        self.text.configure(state="disabled")
