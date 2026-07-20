"""
gui/app.py -- top-level Tk application: a Sender tab and a Receiver tab,
each a fully independent RunPanel (own file, own parser run, own playback).
"""

from __future__ import annotations

import tkinter as tk
from tkinter import ttk

from . import theme
from .combined_pipeline_canvas import CombinedPipelineCanvas
from .run_panel import RunPanel


class App(tk.Tk):
    def __init__(self, logger):
        super().__init__()
        self.logger = logger
        self.title("MPSAS MultiGate Adaptive Throttling -- Visual Simulator")
        self.geometry("1440x900")
        self.configure(bg=theme.BG)
        self.minsize(1100, 700)

        self._style()
        self._build_menu()
        self._build_tabs()
        self._start_maximized()

        self.logger.info("App window constructed")

    def _start_maximized(self):
        # Cross-platform "open full screen by default": Windows/Linux
        # (most window managers) support state('zoomed'); some Linux WMs
        # need the -zoomed attribute instead; macOS doesn't implement
        # 'zoomed' at all, so as a fallback for everything we resize the
        # window to the full screen's own resolution. Wrapped in try/except
        # since a given platform may reject one call before we get to the
        # one that actually works for it.
        try:
            self.state("zoomed")
        except tk.TclError:
            try:
                self.attributes("-zoomed", True)
            except tk.TclError:
                self.geometry(f"{self.winfo_screenwidth()}x{self.winfo_screenheight()}+0+0")

        # F11 toggles true edge-to-edge fullscreen (no title bar); Escape
        # backs out of it. Handy on top of the maximize-by-default above,
        # on any platform.
        self._is_fullscreen = False

        def _toggle_fullscreen(_e=None):
            self._is_fullscreen = not self._is_fullscreen
            self.attributes("-fullscreen", self._is_fullscreen)

        def _exit_fullscreen(_e=None):
            self._is_fullscreen = False
            self.attributes("-fullscreen", False)

        self.bind("<F11>", _toggle_fullscreen)
        self.bind("<Escape>", _exit_fullscreen)

    def _style(self):
        style = ttk.Style(self)
        try:
            style.theme_use("clam")
        except tk.TclError:
            pass
        style.configure("TNotebook", background=theme.BG, borderwidth=0)
        style.configure("TNotebook.Tab", background=theme.PANEL_BG, foreground=theme.TEXT,
                        padding=(16, 8), font=theme.FONT_UI_BOLD)
        style.map("TNotebook.Tab",
                  background=[("selected", theme.ACCENT_DIM)],
                  foreground=[("selected", theme.TEXT)])

    def _build_menu(self):
        menubar = tk.Menu(self)
        file_menu = tk.Menu(menubar, tearoff=0)
        file_menu.add_command(label="Load sender log...", command=lambda: self.sender_panel._choose_file())
        file_menu.add_command(label="Load receiver log...", command=lambda: self.receiver_panel._choose_file())
        file_menu.add_separator()
        file_menu.add_command(label="Exit", command=self.destroy)
        menubar.add_cascade(label="File", menu=file_menu)

        help_menu = tk.Menu(menubar, tearoff=0)
        help_menu.add_command(label="About", command=self._show_about)
        menubar.add_cascade(label="Help", menu=help_menu)
        self.config(menu=menubar)

    def _build_tabs(self):
        self.notebook = ttk.Notebook(self)
        self.notebook.pack(fill="both", expand=True)

        self.sender_panel = RunPanel(self.notebook, "Sender", self.logger)
        self.receiver_panel = RunPanel(self.notebook, "Receiver", self.logger)
        self.full_pipeline_frame = tk.Frame(self.notebook, bg=theme.BG)
        self._build_full_pipeline_tab(self.full_pipeline_frame)

        self.notebook.add(self.sender_panel, text="  Sender  ")
        self.notebook.add(self.receiver_panel, text="  Receiver  ")
        self.notebook.add(self.full_pipeline_frame, text="  Full Pipeline (Sender <-> Receiver)  ")

        self._full_pipeline_animate()

    def _build_full_pipeline_tab(self, parent):
        """The combined, start-to-end view: Sender pipeline -> Firebase / Drive
        -> Receiver pipeline, all in one continuously-animated picture. It reads
        live off whichever SimEngine(s) the Sender/Receiver tabs are already
        driving, so playing either tab (or both) animates this view too."""
        header = tk.Label(
            parent,
            text=("Full send -> store -> receive cycle. Play the Sender and/or Receiver "
                  "tab to animate this view -- chunks leave the Sender gates, fan out to "
                  "Firebase / Drive, and arrive at the Receiver gates."),
            bg=theme.BG, fg=theme.TEXT_DIM, font=theme.FONT_UI, wraplength=1200, justify="left",
        )
        header.pack(fill="x", padx=10, pady=(8, 4))

        self.combined_canvas = CombinedPipelineCanvas(parent, height=440)
        self.combined_canvas.pack(fill="both", expand=True, padx=10, pady=(0, 10))

    def _full_pipeline_animate(self):
        s_run = self.sender_panel.run
        r_run = self.receiver_panel.run
        self.combined_canvas.set_gate_names(
            s_run.gate_names if s_run else [],
            r_run.gate_names if r_run else [],
        )
        self.combined_canvas.set_frames(
            self.sender_panel.engine.current_frame() if s_run else None,
            self.receiver_panel.engine.current_frame() if r_run else None,
            sender_loaded=bool(s_run),
            receiver_loaded=bool(r_run),
        )
        self.combined_canvas.tick_animation()
        self.after(60, self._full_pipeline_animate)

    def _show_about(self):
        from tkinter import messagebox
        messagebox.showinfo(
            "About",
            "MPSAS MultiGate Adaptive Throttling -- Visual Simulator\n\n"
            "Parses server_debug.log files (sender or receiver side) produced "
            "by the MPSAS MultiGate Adaptive Throttling engine and replays the "
            "gate/pipeline behaviour as an interactive, speed-controllable "
            "simulation: physical valve gate knobs, chunk-level droplets, "
            "a dedicated AIMD panel (live sawtooth + schematic "
            "increase/decrease bar per gate), files-per-hour and MB/s over "
            "time, and a live event console.\n\n"
            "The Sender and Receiver tabs are independent. The third tab, "
            "'Full Pipeline', shows the whole send -> store -> receive cycle "
            "in one animated picture: Sender gates -> Firebase / Drive -> "
            "Receiver gates.\n\n"
            "The parser is format-driven, not hard-coded to any single run -- "
            "load any compatible server_debug.log.",
        )
