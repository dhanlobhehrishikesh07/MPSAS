"""
gui/run_panel.py

One full tab's worth of UI for a single server_debug.log:
  - file picker + parse progress bar
  - pipeline visualization (gates/pipes/droplets)
  - gauge panel (per-gate + tick summary dials)
  - fph/mbps strip chart
  - event console
  - playback transport controls

Parsing happens on a background thread so the GUI never freezes on a
270MB log file; progress updates and the final ParsedRun are marshalled
back to the Tk main thread via `after()` polling of a queue.
"""

from __future__ import annotations

import os
import queue
import threading
import time
import tkinter as tk
from tkinter import filedialog, messagebox
from typing import Optional

from . import theme
from .aimd_panel import AimdPanel
from .chart_canvas import ChartCanvas
from .console_panel import EventConsole
from .controls_panel import ControlsPanel
from .gauge_panel import GaugePanel
from .pipeline_canvas import PipelineCanvas
from core.log_parser import parse_log
from core.models import ParsedRun
from core.sim_engine import SimEngine


class RunPanel(tk.Frame):
    def __init__(self, master, role_hint: str, logger, **kw):
        super().__init__(master, bg=theme.BG, **kw)
        self.role_hint = role_hint
        self.logger = logger
        self.run: Optional[ParsedRun] = None
        self.engine = SimEngine()
        self._parse_thread: Optional[threading.Thread] = None
        self._progress_q: "queue.Queue" = queue.Queue()
        self._last_frame_wall = time.time()
        self._animating = False

        self._build_header()
        self._build_body()
        self._poll_progress()

    # -- layout -----------------------------------------------------------
    def _build_header(self):
        header = tk.Frame(self, bg=theme.PANEL_BG_ALT)
        header.pack(fill="x")

        tk.Label(header, text=f"{self.role_hint} log:", bg=theme.PANEL_BG_ALT, fg=theme.TEXT,
                 font=theme.FONT_UI_BOLD).pack(side="left", padx=(8, 4), pady=6)

        self.path_var = tk.StringVar(value="(no file loaded)")
        tk.Label(header, textvariable=self.path_var, bg=theme.PANEL_BG_ALT, fg=theme.TEXT_DIM,
                 font=theme.FONT_MONO_SM, anchor="w").pack(side="left", fill="x", expand=True, padx=4)

        tk.Button(header, text="Select server_debug.log...", command=self._choose_file,
                  bg=theme.ACCENT_DIM, fg=theme.TEXT, relief="flat", font=theme.FONT_UI_BOLD,
                  cursor="hand2").pack(side="right", padx=8, pady=6)

        self.progress = tk.Canvas(self, height=6, bg=theme.BG, highlightthickness=0)
        self.progress.pack(fill="x")
        self._progress_bar_id = None

    def _build_body(self):
        # NOTE: pack() allocates space in the order widgets are packed, not by
        # `side`. The controls bar must be packed (from the bottom) BEFORE
        # anything else claims space with fill="both", expand=True --
        # otherwise it gets squeezed to zero height (invisible).
        self.controls = ControlsPanel(
            self, on_play_pause=self._toggle_play, on_step=self._step,
            on_speed=self._set_speed, on_seek=self._seek, on_zoom=self._zoom,
            on_restart=self._restart,
        )
        self.controls.pack(fill="x", side="bottom")

        # Everything else lives in a scrollable area so that no section
        # (pipeline / gauges / chart / console) is ever clipped or hidden,
        # no matter how small the window gets -- the user can always scroll
        # (mouse wheel, trackpad, or the scrollbar) to reach every widget.
        outer = tk.Frame(self, bg=theme.BG)
        outer.pack(fill="both", expand=True)

        self.body_canvas = tk.Canvas(outer, bg=theme.BG, highlightthickness=0)
        vbar = tk.Scrollbar(outer, orient="vertical", command=self.body_canvas.yview)
        hbar = tk.Scrollbar(outer, orient="horizontal", command=self.body_canvas.xview)
        self.body_canvas.configure(yscrollcommand=vbar.set, xscrollcommand=hbar.set)

        self.body_canvas.grid(row=0, column=0, sticky="nsew")
        vbar.grid(row=0, column=1, sticky="ns")
        hbar.grid(row=1, column=0, sticky="ew")
        outer.grid_rowconfigure(0, weight=1)
        outer.grid_columnconfigure(0, weight=1)

        content = tk.Frame(self.body_canvas, bg=theme.BG)
        self._body_win = self.body_canvas.create_window((0, 0), window=content, anchor="nw")

        def _on_content_configure(_e):
            self.body_canvas.configure(scrollregion=self.body_canvas.bbox("all"))
        content.bind("<Configure>", _on_content_configure)

        def _on_canvas_configure(e):
            # Keep the content at least as wide as the visible canvas so
            # child widgets (which pack with fill="x") stretch correctly,
            # while still allowing it to grow wider (triggering the hbar)
            # if a section (e.g. many gate gauges) genuinely needs more room.
            min_w = e.width
            natural_w = content.winfo_reqwidth()
            self.body_canvas.itemconfig(self._body_win, width=max(min_w, natural_w))
        self.body_canvas.bind("<Configure>", _on_canvas_configure)

        # Mouse-wheel scrolling: active only while the pointer is over this
        # tab's scroll area, so it doesn't fight the other tab or steal the
        # wheel from the pipeline canvas (which uses it for zoom via its own
        # widget-level binding -- widget bindings always win over bind_all).
        def _on_mousewheel(e):
            delta = -1 * (e.delta // 120) if e.delta else 0
            self.body_canvas.yview_scroll(int(delta), "units")

        def _activate_wheel(_e=None):
            self.body_canvas.bind_all("<MouseWheel>", _on_mousewheel)
            self.body_canvas.bind_all("<Button-4>", lambda e: self.body_canvas.yview_scroll(-3, "units"))
            self.body_canvas.bind_all("<Button-5>", lambda e: self.body_canvas.yview_scroll(3, "units"))

        def _deactivate_wheel(_e=None):
            self.body_canvas.unbind_all("<MouseWheel>")
            self.body_canvas.unbind_all("<Button-4>")
            self.body_canvas.unbind_all("<Button-5>")

        outer.bind("<Enter>", _activate_wheel)
        outer.bind("<Leave>", _deactivate_wheel)

        # -- sections, stacked top to bottom, all reachable by scrolling ----
        self.pipeline = PipelineCanvas(content, height=320)
        self.pipeline.pack(fill="x", expand=False)

        sep1 = tk.Frame(content, bg=theme.GRID, height=2)
        sep1.pack(fill="x")

        self.gauges = GaugePanel(content, height=260)
        self.gauges.pack(fill="x", expand=False)

        sep1b = tk.Frame(content, bg=theme.GRID, height=2)
        sep1b.pack(fill="x")

        self.aimd = AimdPanel(content)
        self.aimd.pack(fill="x", expand=False)

        sep2 = tk.Frame(content, bg=theme.GRID, height=2)
        sep2.pack(fill="x")

        self.chart = ChartCanvas(content, height=180)
        self.chart.pack(fill="x", expand=False)

        self.console = EventConsole(content, height=260)
        self.console.pack(fill="both", expand=True)
        self.console.pack_propagate(False)

    # -- file loading -------------------------------------------------------
    def _choose_file(self):
        path = filedialog.askopenfilename(
            title=f"Select {self.role_hint} server_debug.log",
            filetypes=[("Log files", "*.log *.txt"), ("All files", "*.*")],
        )
        if not path:
            return
        self.load_file(path)

    def load_file(self, path: str):
        self.path_var.set(path)
        self.controls.set_status("parsing...")
        self.logger.info("RunPanel[%s]: loading %s", self.role_hint, path)

        def worker():
            def progress_cb(done, total):
                self._progress_q.put(("progress", done, total))
            try:
                run = parse_log(path, progress_cb=progress_cb, logger=self.logger)
                self._progress_q.put(("done", run, None))
            except Exception as exc:
                self.logger.exception("Parse failed for %s", path)
                self._progress_q.put(("error", str(exc), None))

        self._parse_thread = threading.Thread(target=worker, daemon=True)
        self._parse_thread.start()

    def _poll_progress(self):
        try:
            while True:
                kind, a, b = self._progress_q.get_nowait()
                if kind == "progress":
                    self._draw_progress(a / max(1, b))
                elif kind == "done":
                    self._draw_progress(1.0)
                    self._on_parsed(a)
                elif kind == "error":
                    messagebox.showerror("Parse error", f"Failed to parse log:\n{a}")
                    self.controls.set_status("parse failed")
        except queue.Empty:
            pass
        self.after(60, self._poll_progress)

    def _draw_progress(self, frac):
        self.progress.delete("all")
        w = self.progress.winfo_width() or 400
        self.progress.create_rectangle(0, 0, w, 6, fill=theme.GRID, outline="")
        self.progress.create_rectangle(0, 0, w * frac, 6, fill=theme.ACCENT, outline="")

    def _on_parsed(self, run: ParsedRun):
        self.run = run
        self.engine.set_run(run)
        self.pipeline.set_gate_names(run.gate_names)
        self.gauges.set_gate_names(run.gate_names)
        self.aimd.set_gate_names(run.gate_names)
        self.chart.set_run(run, run.baseline_files_per_hour)
        self.console.set_run(run)
        self._render_current()
        self.controls.set_status(self._status_text())
        n_ticks = len(run.ticks)
        messagebox.showinfo(
            "Parse complete",
            f"{self.role_hint} log parsed:\n"
            f"{run.total_lines:,} lines, {n_ticks:,} ticks, "
            f"{len(run.gate_names)} gates, {len(run.events):,} notable events\n"
            f"Run duration: {run.duration_s()/60:.1f} minutes",
        )
        self.logger.info("RunPanel[%s]: parsed OK, %d ticks", self.role_hint, n_ticks)
        if not self._animating:
            self._animating = True
            self._animate()

    # -- playback wiring ----------------------------------------------------
    def _toggle_play(self):
        if not self.run:
            return
        self.engine.toggle()
        self.controls.set_playing_visual(self.engine.playing)

    def _step(self, n):
        if not self.run:
            return
        self.engine.pause()
        self.controls.set_playing_visual(False)
        self.engine.step(n)
        self._render_current()

    def _set_speed(self, speed):
        self.engine.set_speed(speed)

    def _seek(self, frac):
        if not self.run:
            return
        self.engine.seek_fraction(frac)
        # rebuild console reveal state up to this point (allow scrubbing back/fwd)
        self.console.reset()
        self.console.advance_to(self.run.start_ts + self.engine.sim_time)
        self._render_current()

    def _zoom(self, direction):
        if direction > 0:
            self.pipeline.zoom_in()
        elif direction < 0:
            self.pipeline.zoom_out()
        else:
            self.pipeline.reset_view()

    def _restart(self):
        if not self.run:
            return
        self.engine.pause()
        self.engine.restart()
        self.controls.set_playing_visual(False)
        self.console.reset()
        self._render_current()

    def _status_text(self):
        if not self.run:
            return ""
        idx = self.engine.current_tick_index()
        total = len(self.run.ticks)
        elapsed = self.engine.sim_time
        return (f"tick {idx+1}/{total}   sim time {elapsed/60:.1f}m / "
                f"{self.engine.total_span/60:.1f}m   speed {self.engine.speed:g}x")

    # -- animation loop -------------------------------------------------------
    def _animate(self):
        now = time.time()
        dt = now - self._last_frame_wall
        self._last_frame_wall = now
        if self.run:
            was_playing = self.engine.playing
            self.engine.advance(dt)
            if was_playing:
                self._render_current()
            else:
                self.pipeline.tick_animation()
            self.aimd.tick_animation()
            self.controls.set_playing_visual(self.engine.playing)
            self.controls.set_seek_fraction(self.engine.fraction())
            self.controls.set_status(self._status_text())
        self.after(33, self._animate)

    def _render_current(self):
        frame = self.engine.current_frame()
        self.pipeline.set_frame(frame)
        self.pipeline.tick_animation()
        self.gauges.update_from(frame, self.run.baseline_files_per_hour if self.run else None)
        self.aimd.update_from(frame)
        self.chart.set_playhead(self.engine.fraction())
        if self.run:
            self.console.advance_to(self.run.start_ts + self.engine.sim_time)
