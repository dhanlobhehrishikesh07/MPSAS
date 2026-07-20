"""
gui/controls_panel.py

Playback transport bar: play/pause, step back/forward, speed selector,
seek scrubber (drag to any point in the run), zoom in/out/reset, and a
live readout of sim time / tick index.
"""

from __future__ import annotations

import tkinter as tk
from typing import Callable, Optional

from . import theme
from core.sim_engine import SPEED_PRESETS


class ControlsPanel(tk.Frame):
    def __init__(self, master, on_play_pause: Callable, on_step: Callable,
                 on_speed: Callable, on_seek: Callable, on_zoom: Callable,
                 on_restart: Callable, **kw):
        super().__init__(master, bg=theme.PANEL_BG_ALT, **kw)
        self.on_play_pause = on_play_pause
        self.on_step = on_step
        self.on_speed = on_speed
        self.on_seek = on_seek
        self.on_zoom = on_zoom
        self.on_restart = on_restart
        self._seek_dragging = False

        # NOTE: previously every control (transport + speed + zoom + status)
        # lived in ONE row packed with side="left"/"right" and no wrapping.
        # On any window narrower than the row's total required width (e.g.
        # not maximized, or a smaller monitor), the widgets on the right --
        # Zoom, sometimes even Speed/Play -- got pushed past the visible
        # edge of the frame and were effectively invisible, even though they
        # existed. Splitting into two explicit rows means each row's own
        # widgets always fit and are never pushed off-screen by the other
        # group; the window can be resized freely without hiding controls.
        def btn(parent, text, cmd, w=4):
            b = tk.Button(parent, text=text, command=cmd, width=w, bg=theme.PANEL_BG,
                          fg=theme.TEXT, activebackground=theme.ACCENT_DIM,
                          relief="raised", bd=1, font=theme.FONT_UI_BOLD, cursor="hand2")
            return b

        # -- row 1: transport (always the most important controls) --------
        transport_row = tk.Frame(self, bg=theme.PANEL_BG_ALT)
        transport_row.pack(fill="x", padx=6, pady=(4, 2))

        btn(transport_row, "|<", lambda: self.on_restart()).pack(side="left", padx=2)
        btn(transport_row, "<<", lambda: self.on_step(-5)).pack(side="left", padx=2)
        btn(transport_row, "<", lambda: self.on_step(-1)).pack(side="left", padx=2)
        self.play_btn = btn(transport_row, "Play", self._toggle, w=6)
        self.play_btn.pack(side="left", padx=4)
        btn(transport_row, ">", lambda: self.on_step(1)).pack(side="left", padx=2)
        btn(transport_row, ">>", lambda: self.on_step(5)).pack(side="left", padx=2)

        tk.Label(transport_row, text="  Speed:", bg=theme.PANEL_BG_ALT, fg=theme.TEXT,
                 font=theme.FONT_UI).pack(side="left")
        self.speed_var = tk.StringVar(value="25x")
        speed_menu = tk.OptionMenu(transport_row, self.speed_var, *[f"{s:g}x" for s in SPEED_PRESETS],
                                    command=self._speed_changed)
        speed_menu.config(bg=theme.PANEL_BG, fg=theme.TEXT, highlightthickness=0, width=6)
        speed_menu.pack(side="left", padx=4)

        self.status_lbl = tk.Label(transport_row, text="", bg=theme.PANEL_BG_ALT, fg=theme.TEXT_DIM,
                                    font=theme.FONT_MONO_SM)
        self.status_lbl.pack(side="right", padx=8)

        # -- row 2: zoom (secondary controls, own row so it can't crowd
        #    out / get crowded out by the transport row above) ------------
        zoom_row = tk.Frame(self, bg=theme.PANEL_BG_ALT)
        zoom_row.pack(fill="x", padx=6, pady=(0, 2))

        tk.Label(zoom_row, text="Zoom:", bg=theme.PANEL_BG_ALT, fg=theme.TEXT,
                 font=theme.FONT_UI).pack(side="left")
        btn(zoom_row, "-", lambda: self.on_zoom(-1), w=2).pack(side="left", padx=1)
        btn(zoom_row, "reset", lambda: self.on_zoom(0), w=6).pack(side="left", padx=1)
        btn(zoom_row, "+", lambda: self.on_zoom(1), w=2).pack(side="left", padx=1)

        seek_row = tk.Frame(self, bg=theme.PANEL_BG_ALT)
        seek_row.pack(fill="x", padx=8, pady=(0, 6))
        self.seek_scale = tk.Scale(seek_row, from_=0, to=1000, orient="horizontal",
                                    showvalue=False, bg=theme.PANEL_BG_ALT, fg=theme.TEXT,
                                    troughcolor=theme.GRID, highlightthickness=0,
                                    activebackground=theme.ACCENT, sliderrelief="flat")
        self.seek_scale.pack(fill="x")
        self.seek_scale.bind("<ButtonPress-1>", self._seek_start)
        self.seek_scale.bind("<ButtonRelease-1>", self._seek_end)

    def set_playing_visual(self, playing: bool):
        self.play_btn.config(text="Pause" if playing else "Play")

    def set_speed_label(self, speed: float):
        self.speed_var.set(f"{speed:g}x")

    def set_seek_fraction(self, frac: float):
        if self._seek_dragging:
            return
        self.seek_scale.set(int(frac * 1000))

    def set_status(self, text: str):
        self.status_lbl.config(text=text)

    def _toggle(self):
        self.on_play_pause()

    def _speed_changed(self, val):
        speed = float(val.rstrip("x"))
        self.on_speed(speed)

    def _seek_start(self, _e):
        self._seek_dragging = True

    def _seek_end(self, _e):
        self._seek_dragging = False
        frac = self.seek_scale.get() / 1000.0
        self.on_seek(frac)
