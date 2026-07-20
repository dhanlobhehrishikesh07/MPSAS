"""
gui/app.py -- top-level Tk application: a Sender tab and a Receiver tab,
each a fully independent RunPanel (own file, own parser run, own playback).
"""

from __future__ import annotations

import tkinter as tk
from tkinter import ttk

from . import theme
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

        self.logger.info("App window constructed")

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

        self.notebook.add(self.sender_panel, text="  Sender  ")
        self.notebook.add(self.receiver_panel, text="  Receiver  ")

    def _show_about(self):
        from tkinter import messagebox
        messagebox.showinfo(
            "About",
            "MPSAS MultiGate Adaptive Throttling -- Visual Simulator\n\n"
            "Parses server_debug.log files (sender or receiver side) produced "
            "by the MPSAS MultiGate Adaptive Throttling engine and replays the "
            "gate/pipeline behaviour as an interactive, speed-controllable "
            "simulation: AIMD gate knobs, chunk-level droplets, files-per-hour "
            "and MB/s over time, and a live event console.\n\n"
            "The parser is format-driven, not hard-coded to any single run -- "
            "load any compatible server_debug.log.",
        )
