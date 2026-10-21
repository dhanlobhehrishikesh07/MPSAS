"""
gui.py
──────
MPSAS — Tkinter GUI  (v23)

v23 Tab Structure (unchanged from v22 -- see CHANGES_v23.md for what actually changed):
  ✓ Dashboard  – kept fully
  ✓ Servers    – kept, REMOVED portable transfer section
  ✓ Projects   – kept, REMOVED allowed-servers field (all servers allowed)
  ✗ Files      – REMOVED entirely
  ✗ Changes    – REMOVED entirely
  ✓ Sync       – NEW: per-project sync status, inventory viewer, manual sync
  ✓ Debug Log  – kept, updated for v22 events
"""

import tkinter as tk
from tkinter import ttk, filedialog, messagebox, simpledialog
import threading
import datetime
import os
import subprocess
import sys
from pathlib import Path

import debug_logger as log
import core
import threads as tm
from gui_stop_controller import StopController

# System-management layer -- these three are intentionally the ONLY new
# imports gui.py needs for the whole Command Centre feature, and none of
# them import sync_engine:
#   command_center.py -- writes commands to Firebase (unchanged)
#   icl_loader.py      -- the one listener that must live in this process
#                         (calls thread_manager directly, see its docstring)
#   cc_bridge.py       -- (v23) reads Command Centre DISPLAY data (telemetry
#                         + last-action state for every device) from Layer 1
#                         over a local socket, instead of this process
#                         opening its own Firebase listeners for it -- see
#                         MPSAS_Command_Centre_Fix_Guide.md and initiator.py.
import command_center
import icl_loader
import cc_bridge
from system_actions import ACTIONS

# ── Palette ────────────────────────────────────────────────────────────────────
BG     = "#060a10"
BG2    = "#0b121c"
BG3    = "#0f1826"
BORDER = "#1c2a3d"
FG     = "#e8f1fb"
FG2    = "#7c93ad"
ACCENT = "#39e0c8"
ACCENT_DIM = "#1d6f64"  # used for restrained corner-bracket framing, not glow
GREEN  = "#39e0c8"      # "go" / online color now shares the one signature accent
RED    = "#ff5d5d"
GREY_UNKNOWN = "#3a4a5e"  # dot color for "never reported" -- distinct from
                          # BORDER (widget chrome) and from RED
                          # ("registered but currently inactive")
YELLOW = "#ffb454"
PURPLE = "#9d8cff"
ORANGE = "#ffb454"
TEAL   = "#4fd1e8"

FT = ("Consolas", 18, "bold")
FH = ("Consolas", 11, "bold")
FB = ("Consolas", 10)
FS = ("Consolas",  9)
FL = ("Courier New", 9)


# ── Widget helpers ─────────────────────────────────────────────────────────────

def _frame(parent, **kw):
    kw.setdefault("bg", BG2); kw.setdefault("bd", 0)
    kw.setdefault("highlightthickness", 1)
    kw.setdefault("highlightbackground", BORDER)
    return tk.Frame(parent, **kw)

def _bracket(frame, size=10, color=None):
    """Decorate a frame's corners with small HUD-style brackets -- the
    one recurring signature motif of the v21 theme (see design mockup).
    Deliberately restrained: no glow, no animation, just two short
    accent-colored line segments per corner, drawn on tiny transparent
    canvases pinned with place() so they float above the frame's own
    border without affecting its layout or its children's geometry."""
    color = color or ACCENT_DIM
    corners = [
        ("nw", 0, 0),
        ("ne", 1.0, 0),
        ("sw", 0, 1.0),
        ("se", 1.0, 1.0),
    ]
    for anchor, relx, rely in corners:
        cv = tk.Canvas(frame, width=size, height=size, bg=frame["bg"],
                        highlightthickness=0)
        x = -1 if relx == 0 else 1
        y = -1 if rely == 0 else 1
        cv.place(relx=relx, rely=rely, x=x, y=y, anchor=anchor)
        h_start = 0 if relx == 0 else size
        h_end = size * 0.6 if relx == 0 else size * 0.4
        v_start = 0 if rely == 0 else size
        v_end = size * 0.6 if rely == 0 else size * 0.4
        cv.create_line(h_start, v_start, h_end, v_start, fill=color, width=2)
        cv.create_line(h_start, v_start, h_start, v_end, fill=color, width=2)
    return frame

def _btn(parent, text, cmd, color=ACCENT, **kw):
    kw.setdefault("font", FB); kw.setdefault("cursor", "hand2")
    kw.setdefault("relief", "flat"); kw.setdefault("padx", 14); kw.setdefault("pady", 6)
    return tk.Button(parent, text=text, command=cmd,
                     bg=color, fg="#0d1117",
                     activebackground=color, activeforeground="#0d1117", **kw)

def _lbl(parent, text, color=FG, font=FB, **kw):
    return tk.Label(parent, text=text, bg=parent["bg"], fg=color, font=font, **kw)

def _entry(parent, width=30, **kw):
    return tk.Entry(parent, width=width, bg=BG3, fg=FG,
                    insertbackground=ACCENT, relief="flat",
                    highlightthickness=1, highlightbackground=BORDER,
                    highlightcolor=ACCENT, font=FB, **kw)

def _combo(parent, values=None, width=28, **kw):
    return ttk.Combobox(parent, values=values or [], width=width,
                        font=FB, state="readonly", **kw)

def _style_tree():
    s = ttk.Style()
    s.configure("Treeview", background=BG3, foreground=FG,
                 fieldbackground=BG3, rowheight=24, font=("Consolas", 9))
    s.configure("Treeview.Heading", background=BG2, foreground=ACCENT,
                 font=("Consolas", 9, "bold"))
    s.map("Treeview", background=[("selected", "#1f4173")])


# ══════════════════════════════════════════════════════════════════════════════
# Application
# ══════════════════════════════════════════════════════════════════════════════

# ══════════════════════════════════════════════════════════════════════════════
# Application
# ══════════════════════════════════════════════════════════════════════════════

class App(tk.Tk):

    def __init__(self):
        super().__init__()
        log.section("GUI INIT  (v23)")
        self.title("MPSAS v25.4E — Multi-Portable Server System & Architecture")
        self.configure(bg=BG)
        self.geometry("1200x820")
        self.minsize(960, 660)
        # Start maximized, not borderless fullscreen -- title bar and the
        # normal minimize/restore/close controls stay intact. 'zoomed' is
        # the Windows maximize state; fall back gracefully elsewhere.
        try:
            self.state("zoomed")
        except tk.TclError:
            log.debug("[GUI:Init] 'zoomed' state not supported on this platform — using geometry default")

        self._srv_var    = tk.StringVar(value=core.get_device_name())
        self._running    = False
        # Task 6D-3: Stop, Force stop, the drain selector and closing the
        # window are decided by this non-Tk controller (tested without a
        # screen). The window thread never waits for a drain.
        self._ctrl = StopController(tm.thread_manager)
        self._stop_tick_job = None
        self._force_shown = False
        self._closed = False
        self._autoscroll = True
        # Which layer-3-dependent tabs are currently gated off because the
        # core sync engine isn't running yet. Populated in _build_notebook().
        self._gated_tab_indices = []
        self._current_tab_index = 0

        core.set_gui_root(self)
        core.set_gui_callback(self._on_firebase_update)

        # ── Instance-control (icl) bridge ──────────────────────────────
        # This is the one unavoidable in-process hook discussed at length:
        # thread_manager only exists inside this process's memory, so
        # something has to run here to let remote "pause/resume the core
        # engine" commands reach it. icl_loader.py never imports
        # sync_engine and only ever calls tm.thread_manager.start()/.stop()
        # -- the exact same calls self._start()/self._stop() already make.
        #
        # BUGFIX (v22.1): this used to be called RIGHT HERE, synchronously,
        # before Firebase was connected. init_firebase() only actually runs
        # later, on the background thread started below (_bg_firebase_init).
        # icl_loader.attach() calls db.reference(...).listen(...), which
        # requires an already-initialized firebase_admin app -- so at boot
        # this raised every time, got swallowed by the try/except that used
        # to be here, and NOTHING ever ended up listening on gui_control.
        # Result: Layer 1/2 came up fine (pure process-level, no Firebase
        # needed), but any remote "Layer 3 · Start" command just sat at
        # status="pending" forever -- no listener alive to pick it up.
        #
        # Fix: attach() now happens inside _bg_firebase_init(), AFTER
        # init_firebase() has actually succeeded (with retries). This is
        # purely a "when do we register one idle, blocked-on-socket
        # listener on the small gui_control node" change -- it is a
        # completely separate Firebase node/callback from everything
        # sync_engine/thread_manager uses to move files, so it has zero
        # effect on the core sync engine's threads or its ~11k files/hr
        # throughput once Layer 3 is actually running.
        # ────────────────────────────────────────────────────────────────

        self._build_header()
        self._build_status_bar()
        self._build_notebook()

        threading.Thread(target=self._bg_firebase_init, daemon=True).start()
        self._poll_log()
        self._poll_status()
        self.protocol("WM_DELETE_WINDOW", self._on_close)
        log.info("[GUI:Init] GUI ready  (v23)")

        # ── ADD THESE 3 LINES FOR PHASE 3 AUTO-START ──
        import sys
        if "--auto-start" in sys.argv:
            self.after(1000, self._start)
        # ──────────────────────────────────────────────

    # ── Firebase stream callback ───────────────────────────────────────────────
    # NOTE: this method used to be defined twice (an earlier partial stub that
    # only called _dash_refresh(), silently shadowed by this full version since
    # Python keeps the last definition of a repeated method name). The dead
    # stub has been removed as part of the logging-upgrade pass; no runtime
    # behavior changes since the stub was never reachable.

    def _on_firebase_update(self):
        """Called via root.after() whenever Firebase stream delivers new data.

        PERF: this used to unconditionally rebuild all four data tabs
        (Servers/Projects/Sync trees, in full, via clear+reinsert) on every
        tick. _refresh_transfer_list() in particular scales with in-flight
        transfer count -- i.e. it got MORE expensive the faster the core
        engine was syncing, which is backwards from the goal. Now only the
        tab the user is actually looking at gets its treeview rebuilt.
        _dash_refresh() stays unconditional -- it's just label.config()
        calls (including the persistent top status bar), not a tree
        rebuild, so it's cheap regardless of which tab is visible.
        """
        log.debug("[GUI:FirebaseUpdate] refresh triggered by Firebase stream callback")
        self._dash_refresh()
        self._refresh_visible_tab()

    def _refresh_visible_tab(self):
        """Rebuild only the treeview for whichever tab is currently selected."""
        try:
            idx = self.nb.index(self.nb.select())
        except Exception:
            return
        if idx == self._tab_index_by_label.get(" Servers "):
            self._refresh_srv_list()
        elif idx == self._tab_index_by_label.get(" Projects "):
            self._refresh_proj_list()
        elif idx == self._tab_index_by_label.get(" Sync "):
            self._refresh_sync_tab()
        # Dashboard/Command Centre/Debug Log don't need anything here:
        # Dashboard is covered by the unconditional _dash_refresh() above,
        # Command Centre runs its own self-sustaining poll of Layer 1's
        # local IPC bridge (only while visible -- see _cc_bridge_poll_tick),
        # and Debug Log is driven by _poll_log()'s own queue, independent of
        # this callback entirely.

    # ── Header ────────────────────────────────────────────────────────────────

    def _build_header(self):
        h = tk.Frame(self, bg=BG, pady=10)
        h.pack(fill="x", padx=20)
        self._hdr = h
        brand_col = tk.Frame(h, bg=BG); brand_col.pack(side="left")
        _lbl(brand_col, "⬡  MPSAS  ·  Multi-Portable Server System & Architecture", color=ACCENT, font=FT).pack(anchor="w")
        _lbl(brand_col, "v24", color=FG2, font=FS).pack(anchor="w")

        r = tk.Frame(h, bg=BG); r.pack(side="right")
        _lbl(r, "Device:", color=FG2, font=FS).pack(side="left", padx=(0, 4))
        _entry(r, width=24, textvariable=self._srv_var).pack(side="left", padx=(0, 10))
        # Task 6D-3: the one saved drain rule (engine_settings.json), read by
        # the engine, by a remote stop and by the SCL guard
        _lbl(r, "Drain:", color=FG2, font=FS).pack(side="left", padx=(0, 4))
        self._cb_drain = _combo(r, values=self._ctrl.drain_values(), width=18)
        self._cb_drain.set(self._ctrl.current_drain_label())
        self._cb_drain.bind("<<ComboboxSelected>>", self._on_drain_chosen)
        self._cb_drain.pack(side="left", padx=(0, 10))
        self._btn_start = _btn(r, "▶  Start Server", self._start, color=GREEN)
        self._btn_start.pack(side="left", padx=4)
        self._btn_stop = _btn(r, "■  Stop", self._stop, color=RED)
        self._btn_stop.pack(side="left", padx=4)
        self._btn_stop.config(state="disabled")
        # shown only while the engine is closing (see _apply_view). Task 6D-5 (D3):
        # it sits on its own row under the header, not in the crowded button row,
        # where the window edge cut it off ("Force s").
        self._force_row = tk.Frame(self, bg=BG)
        self._btn_force = _btn(self._force_row, "⚡  Force stop", self._on_force_click, color=ORANGE)
        tk.Frame(self, bg=BORDER, height=1).pack(fill="x")

    # ── Status bar ────────────────────────────────────────────────────────────

    def _build_status_bar(self):
        bar = tk.Frame(self, bg=BG3, height=26)
        bar.pack(fill="x", side="bottom")
        self._lbl_srv = tk.Label(bar, text="○  OFFLINE", fg=RED, bg=BG3, font=FS)
        self._lbl_srv.pack(side="left", padx=12)
        tk.Label(bar, text="|", fg=BORDER, bg=BG3, font=FS).pack(side="left")
        self._lbl_fb = tk.Label(bar, text="Firebase: —", fg=FG2, bg=BG3, font=FS)
        self._lbl_fb.pack(side="left", padx=12)
        tk.Label(bar, text="|", fg=BORDER, bg=BG3, font=FS).pack(side="left")
        self._lbl_sync_status = tk.Label(bar, text="Sync: —", fg=FG2, bg=BG3, font=FS)
        self._lbl_sync_status.pack(side="left", padx=12)
        tk.Label(bar, text="|", fg=BORDER, bg=BG3, font=FS).pack(side="left")
        self._lbl_dir = tk.Label(bar, text="", fg=FG2, bg=BG3, font=FS)
        self._lbl_dir.pack(side="left", padx=12)
        self._lbl_time = tk.Label(bar, text="", fg=FG2, bg=BG3, font=FS)
        self._lbl_time.pack(side="right", padx=12)

    # ── Notebook ──────────────────────────────────────────────────────────────

    def _build_notebook(self):
        s = ttk.Style(); s.theme_use("default")
        s.configure("TNotebook", background=BG, borderwidth=0, tabmargins=0)
        s.configure("TNotebook.Tab", background=BG3, foreground=FG2,
                    font=FH, padding=[16, 8], borderwidth=0)
        s.map("TNotebook.Tab",
              background=[("selected", BG2)], foreground=[("selected", ACCENT)])

        self.nb = ttk.Notebook(self)
        self.nb.pack(fill="both", expand=True)
        _style_tree()

        # These four indices map to tabs whose data only exists once the
        # core sync engine (layer 3) is running -- Servers/Projects/Sync
        # read core.LIVE_STATE / core.PROJECT_SYNC_STATE, which stay empty
        # until thread_manager.start() calls start_infrastructure_stream().
        # Dashboard is deliberately NOT gated: it also shows Firebase
        # connectivity / key-file / dir info that's valid before the core
        # engine ever starts. Command Centre and Debug Log are layer-1/2
        # control-plane tabs and must never be gated or slowed down by
        # layer-3 state -- see CHANGES notes on "system command layer
        # must never lag / never depend on core throughput".
        self._tab_gate_labels = {" Servers ", " Projects ", " Sync "}
        self._tab_index_by_label = {}
        self._gated_tab_indices = []

        for idx, (label, builder) in enumerate([
            (" Dashboard ",       self._tab_dashboard),
            (" Servers ",         self._tab_servers),
            (" Projects ",        self._tab_projects),
            (" Sync ",            self._tab_sync),
            (" Command Centre ",  self._tab_command_centre),
            (" Debug Log ",       self._tab_log),
        ]):
            f = tk.Frame(self.nb, bg=BG2)
            self.nb.add(f, text=label)
            builder(f)
            self._tab_index_by_label[label] = idx
            if label in self._tab_gate_labels:
                self._gated_tab_indices.append(idx)

        self.nb.bind("<<NotebookTabChanged>>", self._on_tab_changed)

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 1 – Dashboard
    # ══════════════════════════════════════════════════════════════════════════

    def _tab_dashboard(self, p):
        p.columnconfigure(0, weight=1); p.columnconfigure(1, weight=1)
        p.rowconfigure(1, weight=1)

        _lbl(p, "System Overview", font=FH, color=FG)\
            .grid(row=0, column=0, columnspan=2, sticky="w", padx=20, pady=(16, 8))

        # Left panel – stats
        _bracket(sc := _frame(p))
        sc.grid(row=1, column=0, sticky="nsew", padx=(20, 6), pady=(0, 8))
        sc.columnconfigure(1, weight=1)

        self._dash_labels = {}
        rows_def = [
            ("Firebase",      "firebase",    ACCENT),
            ("Registered",    "registered",  FG),
            ("Online",        "online",      GREEN),
            ("Offline",       "offline",     RED),
            ("Projects",      "projects",    PURPLE),
            ("App Dir",       "app_dir",     FG2),
            ("Server Dir",    "server_dir",  FG2),
            ("Key File",      "key_present", YELLOW),
        ]
        for i, (label, key, color) in enumerate(rows_def):
            _lbl(sc, f"{label}:", color=FG2).grid(
                row=i, column=0, sticky="w", padx=(14, 8), pady=6)
            lv = _lbl(sc, "—", color=color)
            lv.grid(row=i, column=1, sticky="w", pady=6)
            self._dash_labels[key] = lv

        # Right panel – sync activity
        _bracket(sr := _frame(p))
        sr.grid(row=1, column=1, sticky="nsew", padx=(6, 20), pady=(0, 8))
        sr.rowconfigure(1, weight=1)
        _lbl(sr, "Live Sync Activity", color=ACCENT, font=FH)\
            .grid(row=0, column=0, sticky="w", padx=14, pady=(12, 6))
        self._activity_txt = tk.Text(
            sr, bg="#0a0e14", fg=TEAL, font=FL, relief="flat",
            wrap="word", state="disabled", padx=8, pady=4)
        vsb = ttk.Scrollbar(sr, orient="vertical", command=self._activity_txt.yview)
        self._activity_txt.configure(yscrollcommand=vsb.set)
        self._activity_txt.grid(row=1, column=0, sticky="nsew", padx=(14, 0), pady=(0, 14))
        vsb.grid(row=1, column=1, sticky="ns", pady=(0, 14), padx=(0, 8))
        sr.columnconfigure(0, weight=1)

        _btn(p, "⟳  Refresh Dashboard", self._dash_refresh)\
            .grid(row=2, column=0, columnspan=2, pady=(0, 12))

        self._dash_refresh()

    def _dash_refresh(self):
        try:
            snap = core.get_status_snapshot()
            self._dash_labels["firebase"].config(text=snap["firebase"])
            self._dash_labels["registered"].config(
                text=str(len(snap["registered"])) + "  →  " + ", ".join(snap["registered"]) or "—")
            self._dash_labels["online"].config(
                text=str(len(snap["online"])) + "  →  " + ", ".join(snap["online"]) or "—")
            self._dash_labels["offline"].config(
                text=str(len(snap["offline"])) + "  →  " + ", ".join(snap["offline"]) or "—")
            self._dash_labels["projects"].config(
                text=str(len(snap["projects"])))
            self._dash_labels["app_dir"].config(text=snap["app_dir"][-60:])
            self._dash_labels["server_dir"].config(text=snap["server_dir"][-60:])
            self._dash_labels["key_present"].config(
                text="✓ Found" if snap["key_present"] else "✗ Not found",
                fg=GREEN if snap["key_present"] else RED)
            self._lbl_fb.config(text=f"Firebase: {snap['firebase'][:30]}")
            self._lbl_dir.config(text=f"Dir: {snap['server_dir'][-40:]}")

            # Sync status summary
            projs = snap["projects"]
            n_proj = len(projs)
            self._lbl_sync_status.config(
                text=f"Sync: {n_proj} project(s) mirrored",
                fg=GREEN if n_proj > 0 else FG2)
        except Exception as e:
            log.error(f"[GUI:Dashboard] _dash_refresh: {e}", exc_info=True)

    def _add_activity(self, msg: str):
        """Append a line to the activity feed on the dashboard."""
        ts = datetime.datetime.now().strftime("%H:%M:%S")
        line = f"[{ts}]  {msg}\n"
        try:
            self._activity_txt.config(state="normal")
            self._activity_txt.insert("end", line)
            lines = int(self._activity_txt.index("end-1c").split(".")[0])
            if lines > 500:
                self._activity_txt.delete("1.0", "100.0")
            self._activity_txt.config(state="disabled")
            self._activity_txt.see("end")
        except Exception:
            pass

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 2 – Servers 
    # ══════════════════════════════════════════════════════════════════════════

    def _tab_servers(self, p):
        p.columnconfigure(0, weight=1)

        # Register section
        _bracket(c1 := _frame(p)); c1.pack(fill="x", padx=20, pady=(18, 8))
        _lbl(c1, "Register a Server Device", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        r1 = tk.Frame(c1, bg=BG2); r1.pack(fill="x", padx=14, pady=(0, 14))
        _lbl(r1, "Device name:").pack(side="left")
        self._e_reg = _entry(r1, width=28)
        self._e_reg.insert(0, core.get_device_name())
        self._e_reg.pack(side="left", padx=8)
        _btn(r1, "Register", self._do_register, color=GREEN).pack(side="left")

        # Firebase key section
        _bracket(c2 := _frame(p)); c2.pack(fill="x", padx=20, pady=(0, 8))
        _lbl(c2, "Firebase Service Account Key  (serviceAccountKey.json)",
             color=ACCENT, font=FH).pack(anchor="w", padx=14, pady=(12, 6))
        key_status = "✓ Found" if core.FIREBASE_KEY.exists() else "✗ Not found"
        key_color  = GREEN if core.FIREBASE_KEY.exists() else RED
        self._lbl_key_status = _lbl(
            c2, f"Current: {core.FIREBASE_KEY}  [{key_status}]",
            color=key_color, font=FS)
        self._lbl_key_status.pack(anchor="w", padx=14)
        r2 = tk.Frame(c2, bg=BG2); r2.pack(fill="x", padx=14, pady=(6, 14))
        self._e_key = _entry(r2, width=50)
        self._e_key.pack(side="left", padx=(0, 8))
        _btn(r2, "Browse…", self._browse_key).pack(side="left", padx=4)
        _btn(r2, "Load & Connect", self._load_key, color=PURPLE).pack(side="left", padx=4)

        # Google Drive OAuth section
        _bracket(c3 := _frame(p)); c3.pack(fill="x", padx=20, pady=(0, 8))
        _lbl(c3, "Google Drive OAuth  (client_secrets.json – Cloud RAM)",
             color=ACCENT, font=FH).pack(anchor="w", padx=14, pady=(12, 6))
        cs_status = "✓ Found" if core.CLIENT_SECRETS.exists() else "✗ Not found"
        cs_color  = GREEN if core.CLIENT_SECRETS.exists() else RED
        self._lbl_cs_status = _lbl(
            c3, f"Secrets: {core.CLIENT_SECRETS}  [{cs_status}]",
            color=cs_color, font=FS)
        self._lbl_cs_status.pack(anchor="w", padx=14)
        tk_status = "✓ Authorized" if core.TOKEN_FILE.exists() else "○ Not yet authorized"
        tk_color  = GREEN if core.TOKEN_FILE.exists() else YELLOW
        self._lbl_tk_status = _lbl(
            c3, f"Token: {core.TOKEN_FILE}  [{tk_status}]",
            color=tk_color, font=FS)
        self._lbl_tk_status.pack(anchor="w", padx=14)
        r3 = tk.Frame(c3, bg=BG2); r3.pack(fill="x", padx=14, pady=(6, 14))
        _btn(r3, "🔑  Authorize Google Drive", self._do_gdrive_auth, color=ORANGE)\
            .pack(side="left", padx=4)
        _btn(r3, "🗑  Revoke Token", self._do_gdrive_revoke, color=BG3)\
            .pack(side="left", padx=4)

        # Server list
        _bracket(c4 := _frame(p)); c4.pack(fill="both", expand=True, padx=20, pady=(0, 18))
        _lbl(c4, "Registered Servers  (live from Firebase)", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        self._srv_tree = ttk.Treeview(c4, columns=("Name", "Status"), show="headings", height=6)
        for col, w in (("Name", 260), ("Status", 140)):
            self._srv_tree.heading(col, text=col)
            self._srv_tree.column(col, width=w)
        vsb = ttk.Scrollbar(c4, orient="vertical", command=self._srv_tree.yview)
        self._srv_tree.configure(yscrollcommand=vsb.set)
        self._srv_tree.pack(side="left", fill="both", expand=True, padx=(14, 0), pady=(0, 14))
        vsb.pack(side="left", fill="y", pady=(0, 14))
        _btn(c4, "⟳ Refresh", self._refresh_srv_list)\
            .pack(anchor="e", padx=14, pady=(0, 12))
        self._refresh_srv_list()

    def _do_register(self):
        name = self._e_reg.get().strip()
        log.debug(f"[GUI:Register] _do_register() invoked, name={name!r}")
        if not name:
            log.debug("[GUI:Register] empty device name — aborting")
            messagebox.showwarning("Register", "Enter a device name."); return
        try:
            msg = core.register_server(name)
            log.info(f"[GUI:Register] server '{name}' registered: {msg}")
            messagebox.showinfo("Register Server", msg)
            self._refresh_srv_list(); self._dash_refresh()
        except Exception as e:
            log.error(f"[GUI:Register] _do_register failed for '{name}': {e}", exc_info=True)
            messagebox.showerror("Register Server", str(e))

    def _browse_key(self):
        p = filedialog.askopenfilename(title="Select serviceAccountKey.json",
                                        filetypes=[("JSON", "*.json")])
        if p:
            log.debug(f"[GUI:BrowseKey] serviceAccountKey.json path selected: {p}")
            self._e_key.delete(0, "end"); self._e_key.insert(0, p)
        else:
            log.debug("[GUI:BrowseKey] file dialog cancelled")

    def _load_key(self):
        src_text = self._e_key.get().strip()
        log.debug(f"[GUI:LoadKey] _load_key() invoked, src={src_text!r}")
        if not src_text:
            log.debug("[GUI:LoadKey] no path entered — aborting")
            return
        src = Path(src_text)
        if not src.is_file():
            log.warning(f"[GUI:LoadKey] not a file: {src}")
            messagebox.showerror("Firebase Key", f"Not a file:\n{src}"); return
        try:
            dest = core.APP_DIR / "serviceAccountKey.json"
            if src.resolve() != dest.resolve():
                import shutil; shutil.copy2(str(src), str(dest))
                log.info(f"[GUI:LoadKey] copied key {src} -> {dest}")
            else:
                log.debug("[GUI:LoadKey] source already is the active key file — skipping copy")
            ok = core.init_firebase()
            if ok:
                log.info("[GUI:LoadKey] Firebase connected successfully with new key")
                messagebox.showinfo("Firebase", "Connected successfully!")
            else:
                log.error(f"[GUI:LoadKey] Firebase connection failed: {core._firebase_error}")
                messagebox.showerror("Firebase",
                    f"Connection failed.\n{core._firebase_error}\n\nSee Debug Log.")
            self._update_key_status(); self._dash_refresh()
        except Exception as e:
            log.error(f"[GUI:LoadKey] _load_key failed: {e}", exc_info=True)
            messagebox.showerror("Firebase Key", str(e))

    def _update_key_status(self):
        exists = core.FIREBASE_KEY.exists()
        log.debug(f"[GUI:KeyStatus] serviceAccountKey.json present={exists}")
        self._lbl_key_status.config(
            text=f"Current: {core.FIREBASE_KEY}  [{'✓ Found' if exists else '✗ Not found'}]",
            fg=GREEN if exists else RED,
        )

    def _do_gdrive_auth(self):
        log.debug("[GUI:GDriveAuth] _do_gdrive_auth() invoked — launching OAuth thread")

        def _auth():
            try:
                svc = core.get_drive_service()
                if svc:
                    log.info("[GUI:GDriveAuth] OAuth successful, token.json saved")
                    self.after(0, lambda: messagebox.showinfo(
                        "Google Drive", "OAuth successful! token.json saved."))
                    self.after(0, self._update_gdrive_status)
                else:
                    log.warning("[GUI:GDriveAuth] OAuth failed (get_drive_service returned falsy)")
                    self.after(0, lambda: messagebox.showerror(
                        "Google Drive", "OAuth failed. Check Debug Log."))
            except Exception as e:
                # BUGFIX: the exception name 'e' is deleted by Python at the end of this
                # `except` block, so the original lambda (which ran later, via self.after)
                # referenced a name that no longer existed and raised NameError instead of
                # showing the real error. Capturing it as a default argument (err=e) binds
                # the value now, at lambda-creation time, so it survives into the callback.
                log.error(f"[GUI:GDriveAuth] OAuth flow raised: {e}", exc_info=True)
                self.after(0, lambda err=e: messagebox.showerror("Google Drive", str(err)))
        threading.Thread(target=_auth, daemon=True).start()
        messagebox.showinfo("Google Drive Auth",
                            "A browser window will open for Google sign-in.\n"
                            "Please complete the login flow.")

    def _do_gdrive_revoke(self):
        log.debug("[GUI:GDriveRevoke] _do_gdrive_revoke() invoked")
        if core.TOKEN_FILE.exists():
            core.TOKEN_FILE.unlink()
            log.info("[GUI:GDriveRevoke] token.json deleted, Drive access revoked")
            messagebox.showinfo("Revoke", "token.json deleted. Drive access revoked.")
            self._update_gdrive_status()
        else:
            log.debug("[GUI:GDriveRevoke] no token.json present — nothing to revoke")
            messagebox.showinfo("Revoke", "No token.json found.")

    def _update_gdrive_status(self):
        try:
            tk_status = "✓ Authorized" if core.TOKEN_FILE.exists() else "○ Not yet authorized"
            tk_color  = GREEN if core.TOKEN_FILE.exists() else YELLOW
            self._lbl_tk_status.config(text=f"Token: {core.TOKEN_FILE}  [{tk_status}]",
                                        fg=tk_color)
        except Exception:
            log.warning("[GUI:GDriveStatus] failed to update token status label", exc_info=True)

    def _refresh_srv_list(self):
        log.debug("[GUI:ServerList] _refresh_srv_list() invoked")
        try:
            for row in self._srv_tree.get_children():
                self._srv_tree.delete(row)
            snap = core.get_status_snapshot()
            for s in snap["registered"]:
                status = "● Online" if s in snap["online"] else "○ Offline"
                self._srv_tree.insert("", "end", values=(s, status))
        except Exception as e:
            log.error(f"[GUI:ServerList] _refresh_srv_list: {e}", exc_info=True)

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 3 – Projects
    # ══════════════════════════════════════════════════════════════════════════

    def _tab_projects(self, p):
        p.columnconfigure(0, weight=1)

        _bracket(c1 := _frame(p)); c1.pack(fill="x", padx=20, pady=(18, 8))
        _lbl(c1, "Create New Project", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        _lbl(c1,
             "All registered servers will automatically mirror this project folder.",
             color=FG2, font=FS).pack(anchor="w", padx=14)
        fg = tk.Frame(c1, bg=BG2); fg.pack(fill="x", padx=14, pady=(8, 14))
        _lbl(fg, "Project Name:").grid(row=0, column=0, sticky="w", pady=4)
        self._e_pname = _entry(fg, width=34)
        self._e_pname.grid(row=0, column=1, padx=8, pady=4)
        _btn(c1, "✦  Create Project", self._do_create_proj, color=GREEN)\
            .pack(anchor="w", padx=14, pady=(0, 14))

        _bracket(c2 := _frame(p)); c2.pack(fill="both", expand=True, padx=20, pady=(0, 18))
        _lbl(c2, "All Projects  (live from Firebase)", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        cols = ("ID", "Name", "Local Folder", "Sync Status")
        self._proj_tree = ttk.Treeview(c2, columns=cols, show="headings", height=8)
        for col, w in zip(cols, [50, 200, 360, 180]):
            self._proj_tree.heading(col, text=col)
            self._proj_tree.column(col, width=w)
        vsb = ttk.Scrollbar(c2, orient="vertical", command=self._proj_tree.yview)
        self._proj_tree.configure(yscrollcommand=vsb.set)
        self._proj_tree.pack(side="left", fill="both", expand=True, padx=(14, 0), pady=(0, 14))
        vsb.pack(side="left", fill="y", pady=(0, 14))
        br = tk.Frame(c2, bg=BG2); br.pack(fill="x", padx=14, pady=(0, 12))
        _btn(br, "⟳ Refresh", self._refresh_proj_list).pack(side="left", padx=4)
        _btn(br, "📂 Open Folder", self._open_proj_folder).pack(side="left", padx=4)
        _btn(br, "🔄 Force Replay Journal", self._do_force_replay, color=ORANGE)\
            .pack(side="left", padx=4)
        self._refresh_proj_list()

    def _do_create_proj(self):
        name = self._e_pname.get().strip()
        log.debug(f"[GUI:CreateProject] _do_create_proj() invoked, name={name!r}")
        if not name:
            log.debug("[GUI:CreateProject] empty project name — aborting")
            messagebox.showwarning("Create Project", "Enter a project name."); return
        try:
            msg = core.register_project(name)
            log.info(f"[GUI:CreateProject] project '{name}' created: {msg}")
            messagebox.showinfo("Create Project", msg)
            self._add_activity(f"Project created: {name}")
            self._refresh_proj_list(); self._dash_refresh()
        except Exception as e:
            log.error(f"[GUI:CreateProject] _do_create_proj failed for '{name}': {e}", exc_info=True)
            messagebox.showerror("Create Project", str(e))

    def _refresh_proj_list(self):
        log.debug("[GUI:ProjectList] _refresh_proj_list() invoked")
        try:
            for row in self._proj_tree.get_children():
                self._proj_tree.delete(row)
            for row in core.read_projects():
                if len(row) >= 2:
                    proj_name = row[1].strip() if len(row) > 1 else str(row[0])
                    folder    = str(core.SERVER_DIR / proj_name)
                    folder_exists = Path(folder).exists()
                    sync_st   = "✓ Folder exists" if folder_exists else "⚠ Creating…"
                    self._proj_tree.insert("", "end", values=(row[0], proj_name, folder, sync_st))
        except Exception as e:
            log.error(f"[GUI:ProjectList] _refresh_proj_list: {e}", exc_info=True)

    def _open_proj_folder(self):
        sel = self._proj_tree.selection()
        if not sel:
            log.debug("[GUI:OpenFolder] no project selected — aborting")
            messagebox.showinfo("Open Folder", "Select a project first."); return
        folder = Path(self._proj_tree.item(sel[0])["values"][2])
        if folder.exists():
            log.debug(f"[GUI:OpenFolder] opening {folder}")
            _explorer(folder)
        else:
            log.warning(f"[GUI:OpenFolder] folder not found: {folder}")
            messagebox.showwarning("Open Folder", f"Folder not found:\n{folder}")

    def _do_force_replay(self):
        sel = self._proj_tree.selection()
        if not sel:
            log.debug("[GUI:ForceReplay] no project selected — aborting")
            messagebox.showinfo("Replay", "Select a project first."); return
        proj_name = str(self._proj_tree.item(sel[0])["values"][1])
        log.info(f"[GUI:ForceReplay] force replay requested for project '{proj_name}'")

        def _replay():
            try:
                core.replay_journal(proj_name)
                log.info(f"[GUI:ForceReplay] replay complete for '{proj_name}'")
                self.after(0, lambda: messagebox.showinfo(
                    "Replay", f"Journal replay complete for: {proj_name}"))
                self.after(0, self._refresh_sync_tab)
            except Exception as e:
                log.error(f"[GUI:ForceReplay] replay failed for '{proj_name}': {e}", exc_info=True)
                self.after(0, lambda err=e: messagebox.showerror(
                    "Replay", f"Replay failed for {proj_name}:\n{err}"))
        threading.Thread(target=_replay, daemon=True).start()
        messagebox.showinfo("Replay", f"Journal replay started for: {proj_name}\nSee Debug Log.")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 4 – Sync
    # ══════════════════════════════════════════════════════════════════════════

    def _tab_sync(self, p):
        p.columnconfigure(0, weight=1)
        p.columnconfigure(1, weight=1)
        p.rowconfigure(2, weight=1)

        _lbl(p, "Project Sync Status  (3-Index Distributed Mirror)",
             font=FH, color=ACCENT).grid(row=0, column=0, columnspan=2,
                                           sticky="w", padx=20, pady=(16, 8))

        _bracket(ct := _frame(p)); ct.grid(row=1, column=0, sticky="nsew", padx=(20, 6), pady=(0, 8))
        _lbl(ct, "Active Transfers  (Google Drive Cloud RAM)", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        cols_t = ("Project", "File UUID", "File Name", "Status", "Progress")
        self._xfer_tree = ttk.Treeview(ct, columns=cols_t, show="headings", height=6)
        for col, w in zip(cols_t, [120, 100, 180, 100, 80]):
            self._xfer_tree.heading(col, text=col)
            self._xfer_tree.column(col, width=w)
        vsb_t = ttk.Scrollbar(ct, orient="vertical", command=self._xfer_tree.yview)
        self._xfer_tree.configure(yscrollcommand=vsb_t.set)
        self._xfer_tree.pack(side="left", fill="both", expand=True,
                             padx=(14, 0), pady=(0, 14))
        vsb_t.pack(side="left", fill="y", pady=(0, 14))

        _bracket(ci := _frame(p)); ci.grid(row=1, column=1, sticky="nsew", padx=(6, 20), pady=(0, 8))
        ci.rowconfigure(1, weight=1)
        _lbl(ci, "Inventory Index  (Flat UUID Map)", color=ACCENT, font=FH)\
            .grid(row=0, column=0, columnspan=3, sticky="w", padx=14, pady=(12, 6))

        sel_row = tk.Frame(ci, bg=BG2)
        sel_row.grid(row=0, column=0, sticky="w", padx=14, pady=(0, 6))
        _lbl(sel_row, "Project:").pack(side="left")
        self._cb_inv_proj = _combo(sel_row, width=22)
        self._cb_inv_proj.pack(side="left", padx=8)
        _btn(sel_row, "Load", self._load_inventory, color=PURPLE).pack(side="left", padx=4)

        cols_i = ("UUID", "Type", "Name", "Parent ID", "Size", "Hash")
        self._inv_tree = ttk.Treeview(ci, columns=cols_i, show="headings", height=8)
        for col, w in zip(cols_i, [110, 60, 160, 110, 80, 80]):
            self._inv_tree.heading(col, text=col)
            self._inv_tree.column(col, width=w)
        vsb_i = ttk.Scrollbar(ci, orient="vertical", command=self._inv_tree.yview)
        self._inv_tree.configure(yscrollcommand=vsb_i.set)
        self._inv_tree.grid(row=1, column=0, columnspan=2, sticky="nsew",
                            padx=(14, 0), pady=(0, 14))
        vsb_i.grid(row=1, column=2, sticky="ns", pady=(0, 14), padx=(0, 8))
        ci.columnconfigure(0, weight=1)

        _bracket(cj := _frame(p))
        cj.grid(row=2, column=0, columnspan=2, sticky="nsew", padx=20, pady=(0, 18))
        cj.rowconfigure(1, weight=1)
        _lbl(cj, "Journal Index  (Change History)", color=ACCENT, font=FH)\
            .grid(row=0, column=0, sticky="w", padx=14, pady=(12, 6))
        sel_row2 = tk.Frame(cj, bg=BG2)
        sel_row2.grid(row=0, column=1, sticky="w", padx=14, pady=(0, 6))
        self._cb_jrn_proj = _combo(sel_row2, width=22)
        self._cb_jrn_proj.pack(side="left", padx=8)
        _btn(sel_row2, "Load Journal", self._load_journal, color=TEAL).pack(side="left", padx=4)
        _btn(sel_row2, "⟳ Refresh All", self._refresh_sync_tab).pack(side="left", padx=4)

        cols_j = ("GSID", "Action", "UUID", "Origin", "Timestamp")
        self._jrn_tree = ttk.Treeview(cj, columns=cols_j, show="headings", height=8)
        for col, w in zip(cols_j, [200, 100, 110, 140, 140]):
            self._jrn_tree.heading(col, text=col)
            self._jrn_tree.column(col, width=w)
        vsb_j = ttk.Scrollbar(cj, orient="vertical", command=self._jrn_tree.yview)
        self._jrn_tree.configure(yscrollcommand=vsb_j.set)
        self._jrn_tree.grid(row=1, column=0, columnspan=2, sticky="nsew",
                            padx=(14, 0), pady=(0, 14))
        vsb_j.grid(row=1, column=2, sticky="ns", pady=(0, 14), padx=(0, 8))
        cj.columnconfigure(0, weight=1)

        self._refresh_sync_tab()

    def _refresh_sync_tab(self):
        log.debug("[GUI:SyncTab] _refresh_sync_tab() invoked")
        try:
            proj_names = [r[1] for r in core.read_projects() if len(r) > 1]
            for cb in (self._cb_inv_proj, self._cb_jrn_proj):
                cb["values"] = proj_names
                if proj_names and not cb.get():
                    cb.current(0)
        except Exception as e:
            log.error(f"[GUI:SyncTab] _refresh_sync_tab: {e}", exc_info=True)

        self._refresh_transfer_list()

    def _refresh_transfer_list(self):
        """
        FIXED: High-velocity UI refresh.
        Removes deepcopy to prevent main-thread lockup and GUI freezing.
        """
        try:
            # Clear the treeview first
            for row in self._xfer_tree.get_children():
                self._xfer_tree.delete(row)
    
            # 1. Acquire lock only long enough to get project names
            with core.PROJECT_SYNC_LOCK:
                proj_names = list(core.PROJECT_SYNC_STATE.keys())

            for proj_name in proj_names:
                # 2. Acquire lock briefly to grab a shallow copy of the transfer dict
                with core.PROJECT_SYNC_LOCK:
                    transfer_data = core.PROJECT_SYNC_STATE.get(proj_name, {}).get("transfer", {}).copy()
                
                if not isinstance(transfer_data, dict):
                    continue
                
                # 3. Iterate through the shallow copy (much faster than deepcopy)
                for file_uuid, entry in transfer_data.items():
                    if not isinstance(entry, dict):
                        continue
                    
                    status = entry.get("status", "?")
                    fname  = entry.get("file_name", "?")
                    total  = entry.get("total_chunks", 1)
                
                    chunks_raw = entry.get("chunks", {})
                    
                    # Fast chunk counting logic
                    if isinstance(chunks_raw, dict):
                        chunks_iterable = chunks_raw.values()
                    else:
                        chunks_iterable = chunks_raw
                
                    done_c = len([c for c in chunks_iterable 
                                  if isinstance(c, dict) and c.get("status") == "READY"])
                
                    progress = f"{done_c}/{total}"
                    
                    # Insert into the UI
                    self._xfer_tree.insert("", "end",
                        values=(proj_name, file_uuid[:12], fname, status, progress))
                        
        except Exception as e:
            log.error(f"[GUI:TransferList] _refresh_transfer_list error: {e}", exc_info=True)

    def _load_inventory(self):
        proj = self._cb_inv_proj.get().strip()
        log.debug(f"[GUI:Inventory] _load_inventory() invoked, project={proj!r}")
        if not proj:
            log.debug("[GUI:Inventory] no project selected — aborting")
            messagebox.showinfo("Inventory", "Select a project."); return
        try:
            for row in self._inv_tree.get_children():
                self._inv_tree.delete(row)
            inv = core.get_local_inventory(proj)
            for uid, meta in inv.get("files", {}).items():
                self._inv_tree.insert("", "end", values=(
                    uid[:12], "FILE",
                    meta.get("name", "?"),
                    (meta.get("parent_id", "?") or "root")[:12],
                    meta.get("size_bytes", 0),
                    (meta.get("checksum", "?") or "")[:8],
                ))
            for uid, meta in inv.get("folders", {}).items():
                self._inv_tree.insert("", "end", values=(
                    uid[:12], "FOLDER",
                    meta.get("name", "?"),
                    (meta.get("parent_id", "?") or "root")[:12],
                    "—", "—",
                ))
            log.debug(f"[GUI:Inventory] loaded inventory for '{proj}': "
                      f"{len(inv.get('files', {}))} files, {len(inv.get('folders', {}))} folders")
        except Exception as e:
            log.error(f"[GUI:Inventory] _load_inventory failed for '{proj}': {e}", exc_info=True)
            messagebox.showerror("Inventory", str(e))

    def _load_journal(self):
        proj = self._cb_jrn_proj.get().strip()
        log.debug(f"[GUI:Journal] _load_journal() invoked, project={proj!r}")
        if not proj:
            log.debug("[GUI:Journal] no project selected — aborting")
            messagebox.showinfo("Journal", "Select a project."); return
        def _fetch():
            try:
                data = core._fb_get(core.journal_path(proj))
                log.debug(f"[GUI:Journal] fetched {len(data) if isinstance(data, dict) else 0} "
                          f"journal entries for '{proj}'")
                self.after(0, lambda: self._populate_journal(data))
            except Exception as e:
                # BUGFIX: same class of bug as _do_gdrive_auth — 'e' is unbound by the time
                # the deferred lambda runs via self.after(). Bind it as a default argument.
                log.error(f"[GUI:Journal] fetch failed for '{proj}': {e}", exc_info=True)
                self.after(0, lambda err=e: messagebox.showerror("Journal", str(err)))
        threading.Thread(target=_fetch, daemon=True).start()

    def _populate_journal(self, data):
        try:
            for row in self._jrn_tree.get_children():
                self._jrn_tree.delete(row)
            if not isinstance(data, dict):
                return
            for gsid, entry in sorted(data.items(), reverse=True):
                if not isinstance(entry, dict):
                    continue
                ts = entry.get("timestamp", 0)
                ts_str = datetime.datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S") \
                         if ts else "?"
                self._jrn_tree.insert("", "end", values=(
                    gsid[:24],
                    entry.get("action", "?"),
                    (entry.get("uuid", "?") or "")[:12],
                    entry.get("origin", "?"),
                    ts_str,
                ))
        except Exception as e:
            log.error(f"[GUI:Journal] _populate_journal: {e}", exc_info=True)

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 5 – Debug Log
    # ══════════════════════════════════════════════════════════════════════════

    def _tab_log(self, p):
        p.rowconfigure(1, weight=1); p.columnconfigure(0, weight=1)

        tb = tk.Frame(p, bg=BG2); tb.grid(row=0, column=0, sticky="ew")
        _lbl(tb, "  Live Debug Console", color=ACCENT, font=FH)\
            .pack(side="left", padx=8, pady=8)

        self._log_filter = tk.StringVar(value="ALL")
        for lvl, col in [("ALL", FG2), ("DEBUG", ACCENT), ("INFO", GREEN),
                          ("WARNING", YELLOW), ("ERROR", RED)]:
            tk.Radiobutton(tb, text=lvl, variable=self._log_filter, value=lvl,
                           command=self._refilter_log,
                           bg=BG2, fg=col, selectcolor=BG3,
                           activebackground=BG2, font=FS).pack(side="left", padx=4)

        _btn(tb, "🗑 Clear",      self._clear_log,    color=BG3).pack(side="right", padx=8)
        _btn(tb, "📄 Open File",  self._open_log_file          ).pack(side="right", padx=4)
        _btn(tb, "↕ Auto-scroll", self._toggle_scroll, color=BG3).pack(side="right", padx=4)
        _btn(tb, "📁 Open Log Dir", self._open_log_dir, color=BG3).pack(side="right", padx=4)

        lf = tk.Frame(p, bg=BG); lf.grid(row=1, column=0, sticky="nsew")
        lf.rowconfigure(0, weight=1); lf.columnconfigure(0, weight=1)

        self._log_txt = tk.Text(lf, bg="#0a0e14", fg=FG, font=FL,
                                 relief="flat", wrap="word", state="disabled",
                                 padx=8, pady=4, selectbackground=BG3)
        vsb = ttk.Scrollbar(lf, orient="vertical", command=self._log_txt.yview)
        self._log_txt.configure(yscrollcommand=vsb.set)
        self._log_txt.grid(row=0, column=0, sticky="nsew")
        vsb.grid(row=0, column=1, sticky="ns")

        for tag, col in [("DEBUG", ACCENT), ("INFO", GREEN),
                          ("WARNING", YELLOW), ("ERROR", RED), ("CRITICAL", "#ff3333")]:
            self._log_txt.tag_config(tag, foreground=col)

        self._log_entries: list = []

    def _append_log_entry(self, level: str, msg: str):
        """Kept for backward compatibility (single-entry path). New code
        should go through _append_log_entries() which batches the Tk
        widget writes — see v25 Item 3."""
        self._append_log_entries([{"level": level, "msg": msg}])

    def _append_log_entries(self, entries: list):
        """
        v25 Item 3: batch the Text widget insert. Instead of one
        Text.insert() per line, join everything that passes the current
        filter into ONE insert() call per Tk tick (Tk's Text.insert
        supports multiple text/tag pairs in a single call:
        insert(index, text1, tags1, text2, tags2, ...)), and run the
        line-count check / bulk trim once per batch instead of once
        per line. The Activity-feed keyword scan still runs per-line
        (it's a per-line logical decision, just not a per-line widget
        write).
        """
        if not entries:
            return

        filt = self._log_filter.get()
        insert_args = []  # flat: [text1, tags1, text2, tags2, ...]

        for e in entries:
            level, msg = e["level"], e["msg"]
            self._log_entries.append((level, msg))

            if filt == "ALL" or level == filt:
                insert_args.append(msg + "\n")
                insert_args.append(level)

            if level in ("INFO", "WARNING", "ERROR"):
                for kw in ("[Sync]", "[Watcher]", "[Journal]", "[Transfer]", "[Upload]", "[Download]",
                           "[Apply]", "[Replay]", "[Janitor]"):
                    if kw in msg:
                        self._add_activity(msg.split("|")[-1].strip())
                        break

        # v25 Item 4: RAM buffer trim — UI responsiveness knob only, no
        # relationship to server_debug.log completeness (that's guaranteed
        # by the dispatcher thread in debug_logger.py regardless of this).
        if len(self._log_entries) > 5000:
            self._log_entries = self._log_entries[-4000:]

        if insert_args:
            self._log_txt.config(state="normal")
            self._log_txt.insert("end", *insert_args)
            lines = int(self._log_txt.index("end-1c").split(".")[0])
            if lines > 3200:
                self._log_txt.delete("1.0", "800.0")
            self._log_txt.config(state="disabled")
            if self._autoscroll:
                self._log_txt.see("end")

    def _refilter_log(self):
        self._log_txt.config(state="normal")
        self._log_txt.delete("1.0", "end")
        filt = self._log_filter.get()
        for level, msg in self._log_entries:
            if filt == "ALL" or level == filt:
                self._log_txt.insert("end", msg + "\n", level)
        self._log_txt.config(state="disabled")
        if self._autoscroll: self._log_txt.see("end")

    def _clear_log(self):
        self._log_entries.clear()
        self._log_txt.config(state="normal"); self._log_txt.delete("1.0", "end")
        self._log_txt.config(state="disabled")

    def _toggle_scroll(self):
        self._autoscroll = not self._autoscroll

    def _open_log_file(self):
        log.debug(f"[GUI:OpenLogFile] opening {log.LOG_FILE}")
        _explorer(log.LOG_FILE)

    def _open_log_dir(self):
        log.debug(f"[GUI:OpenLogDir] opening {log.LOG_DIR}")
        _explorer(log.LOG_DIR)

    # v25 Item 2: hard cap on how many queue items one Tk tick will drain.
    # Tuned with headroom above the steady ~11,000 files/hr log volume;
    # if more than this remains, it's picked up on the NEXT tick instead
    # of extending the current one — nothing is lost, it just catches up
    # over a few ticks instead of stalling the UI for the whole backlog.
    _LOG_POLL_MAX_PER_TICK = 300

    def _poll_log(self):
        batch = []
        try:
            for _ in range(self._LOG_POLL_MAX_PER_TICK):
                e = log.log_queue.get_nowait()
                batch.append(e)
        except Exception:
            pass
        if batch:
            self._append_log_entries(batch)
        self.after(150, self._poll_log)

    def _poll_status(self):
        self._lbl_time.config(text=datetime.datetime.now().strftime("%H:%M:%S"))
        # v24: reconcile self._running (and the Start/Stop buttons) against
        # the engine's actual state. Previously self._running was only ever
        # set inside _start()/_stop()'s own click handlers, so a remote
        # icl-triggered start/stop left the local buttons showing the old
        # state indefinitely (only _update_tab_availability, below, reacted
        # to it). This reuses the tick that already runs every 2s for
        # _update_tab_availability -- no new thread, no new polling.
        # Task 6D-3: the controller reads the engine state and the stop status
        # board, so a closing started remotely (ICL or the SCL guard) shows as
        # CLOSING here too. is_running() alone is False while draining, which
        # used to show OFFLINE and enable Start in the middle of a drain.
        v = self._ctrl.view(self._srv_var.get())
        self._apply_view(v)
        if v["mode"] == "online":
            self._dash_refresh()
        elif v["mode"] in ("closing", "starting"):
            self._ensure_stop_tick()
        # Polled rather than only checked in _start()/_stop(), because the
        # core engine's running state can also flip via a remote icl
        # command (shutdown_server_instance/restart_server_instance),
        # dispatched on its own thread -- the local button isn't the only
        # source of truth. Command Centre / Debug Log are never touched
        # here; they stay live regardless of core engine state.
        self._update_tab_availability()
        self.after(2000, self._poll_status)

    def _update_tab_availability(self):
        """Enable/disable Servers, Projects, Sync depending on whether
        core.LIVE_STATE / core.PROJECT_SYNC_STATE actually have data in
        them -- which only happens once thread_manager.start() has run.
        Dashboard, Command Centre, and Debug Log are never gated: they
        either have meaning independent of the core engine, or (Command
        Centre) must stay usable specifically so it can be the thing that
        starts the core engine in the first place."""
        try:
            is_running = tm.thread_manager.is_running()
        except Exception:
            is_running = False

        new_state = "normal" if is_running else "disabled"
        for idx in self._gated_tab_indices:
            try:
                current_state = str(self.nb.tab(idx, "state"))
                if current_state == new_state:
                    continue
                # If the tab about to be disabled is currently selected,
                # move off it first so the user isn't left staring at a
                # disabled tab with no visible content.
                if new_state == "disabled" and self.nb.index(self.nb.select()) == idx:
                    self.nb.select(self._tab_index_by_label[" Dashboard "])
                self.nb.tab(idx, state=new_state)
            except Exception as e:
                log.debug(f"[GUI:TabGate] could not set tab {idx} state: {e}")

    def _start(self):
        name = self._srv_var.get().strip()
        log.debug(f"[GUI:Start] _start() invoked, name={name!r}")
        if not name:
            log.debug("[GUI:Start] empty device name — aborting")
            messagebox.showwarning("Start", "Enter a device name."); return
        if self._running:
            log.debug("[GUI:Start] already running — ignoring duplicate start")
            return
        if self._ctrl.closing:
            log.debug("[GUI:Start] engine is closing — ignoring start until it has stopped")
            return
        if self._ctrl.starting:
            log.debug("[GUI:Start] engine is already starting — ignoring duplicate start")
            return
        try:
            # v24: ensure_dirs/register_server/start is one shared sequence on
            # thread_manager (full_start), so this button and a remote Command
            # Centre "Layer 3 · Start" do the same thing.
            # Task 6D-5 (D2): it now runs on its own thread. It takes minutes
            # (bandwidth calibration) and used to run on this window thread, which
            # then showed "Not Responding". The window shows STARTING meanwhile.
            self._ctrl.click_start(name)
            log.info(f"[GUI:Start] start for '{name}' handed to the starter")
            self._apply_view(self._ctrl.view(name))
            self._ensure_stop_tick()
        except Exception as e:
            log.error(f"[GUI:Start] _start failed for '{name}': {e}", exc_info=True)
            messagebox.showerror("Start Server", str(e))

    def _on_start_finished(self, h):
        name = self._srv_var.get().strip()
        if h.error:
            log.error(f"[GUI:Start] start for '{name}' failed: {h.error}")
            self._add_activity(f"Start failed: {name}: {h.error}")
            messagebox.showerror("Start Server", h.error)
        else:
            log.info(f"[GUI:Start] server '{name}' started  [v24]")
            self._add_activity(f"Server started: {name}")
        self._dash_refresh(); self._refresh_srv_list()

    def _stop(self):
        name = self._srv_var.get().strip()
        log.debug(f"[GUI:Stop] _stop() invoked, name={name!r}")
        try:
            # Task 6D-3: the stop runs on the dedicated closer thread
            # (begin_stop); this handler returns at once, so the window stays
            # alive and shows how many files are left. Same full_stop sequence
            # as a remote shutdown.
            h = self._ctrl.click_stop()
            if h is None:
                log.debug("[GUI:Stop] nothing to stop")
                return
            log.info(f"[GUI:Stop] stop for '{name}' handed to the closer")
            self._apply_view(self._ctrl.view(name))
            self._ensure_stop_tick()
        except Exception as e:
            log.error(f"[GUI:Stop] _stop failed for '{name}': {e}", exc_info=True)

    # -- Task 6D-3: closing progress, Force stop, drain selector ---------------

    _VIEW_COLORS = {"green": GREEN, "red": RED, "yellow": YELLOW}

    def _apply_view(self, v):
        """Show what the controller says: status line, button states, and the
        Force stop button (visible only while closing)."""
        self._running = v["running"]
        self._btn_start.config(state="normal" if v["start_enabled"] else "disabled")
        self._btn_stop.config(state="normal" if v["stop_enabled"] else "disabled")
        if v["force_visible"]:
            self._btn_force.config(text=v["force_text"],
                                   state="normal" if v["force_enabled"] else "disabled")
            if not self._force_shown:
                self._force_row.pack(fill="x", padx=20, pady=(0, 6), after=self._hdr)
                self._btn_force.pack(side="right", padx=4)
                self._force_shown = True
        elif self._force_shown:
            self._btn_force.pack_forget()
            self._force_row.pack_forget()
            self._force_shown = False
        self._lbl_srv.config(text=v["text"], fg=self._VIEW_COLORS.get(v["color"], FG2))

    def _ensure_stop_tick(self):
        if self._stop_tick_job is None:
            self._stop_tick_job = self.after(250, self._stop_tick)

    def _stop_tick(self):
        """Fast refresh (4 times a second) only while the engine is closing or starting."""
        self._stop_tick_job = None
        v = self._ctrl.view(self._srv_var.get())
        self._apply_view(v)
        h = self._ctrl.take_finished()
        if h is not None:
            self._on_stop_finished(h)
        hs = self._ctrl.take_start_finished()
        if hs is not None:
            self._on_start_finished(hs)
        if v["mode"] in ("closing", "starting"):
            self._ensure_stop_tick()
        elif self._ctrl.exit_ready():
            self._finish_close()

    def _on_stop_finished(self, h):
        name = self._srv_var.get().strip()
        if h.error:
            log.error(f"[GUI:Stop] stop for '{name}' failed: {h.error}")
            self._add_activity(f"Stop failed: {name}: {h.error}")
        else:
            log.info(f"[GUI:Stop] server '{name}' stopped")
            self._add_activity(f"Server stopped: {name}")
        self._dash_refresh(); self._refresh_srv_list()

    def _on_force_click(self):
        if not messagebox.askyesno(
                "Force stop",
                "Force stop ends the wait for running files now.\n"
                "Files that are still running are saved and picked up again at the next start.\n\n"
                "Force stop?"):
            return
        self._ctrl.click_force()
        self._apply_view(self._ctrl.view(self._srv_var.get()))

    def _on_drain_chosen(self, _event=None):
        label = self._cb_drain.get()
        res = self._ctrl.choose_drain(label)
        if res == "custom_needed":
            val = simpledialog.askfloat("Drain time",
                                        "Seconds to wait for running files when stopping:",
                                        parent=self, minvalue=1.0)
            if val is not None:
                try:
                    self._ctrl.set_drain_seconds(val)
                except ValueError as e:
                    messagebox.showwarning("Drain time", str(e))
        self._cb_drain.config(values=self._ctrl.drain_values())
        self._cb_drain.set(self._ctrl.current_drain_label())

    def _bg_firebase_init(self):
        log.debug("[GUI:BgInit] background Firebase init started")
        ok = False
        try:
            ok = core.init_firebase()
            log.info(f"[GUI:BgInit] init_firebase() result={ok}")
        except Exception as e:
            # BUGFIX: previously unguarded — an exception here would silently kill this
            # daemon thread with no message anywhere (not even the console), leaving the
            # GUI's "Firebase: —" status stuck forever with zero diagnostic trail.
            log.error(f"[GUI:BgInit] init_firebase() raised: {e}", exc_info=True)
        self.after(0, self._dash_refresh)
        self.after(0, self._update_key_status)

        # ── Instance-control (icl) bridge — attach only once Firebase is live ──
        # See the long comment in __init__ for why this moved here instead of
        # being called synchronously at construction time. This still runs
        # entirely on this background daemon thread -- never on the Tk main
        # thread, and never on any thread sync_engine/thread_manager uses --
        # so retrying a couple of times at boot costs nothing towards the
        # core engine's throughput. icl_loader.attach() itself is a one-shot
        # registration of an event-driven Firebase listener (idle until a
        # command actually arrives on gui_control), not a poll loop, so once
        # attached it has zero ongoing cost either.
        if ok:
            self._attach_icl_loader()
        else:
            log.warning("[GUI:BgInit] init_firebase() failed — will retry before "
                        "attaching icl_loader (Layer 3 remote control needs Firebase up)")
            self._retry_icl_attach(attempt=1)

    def _attach_icl_loader(self):
        try:
            icl_loader.attach(thread_manager=tm.thread_manager, device_name=core.get_device_name())
            log.info("[GUI:BgInit] icl_loader attached — Layer 3 remote commands will now be picked up")
        except Exception as e:
            log.error(f"[GUI:BgInit] icl_loader.attach() failed: {e}", exc_info=True)
            self._retry_icl_attach(attempt=1)

    def _retry_icl_attach(self, attempt, max_attempts=5, delay_s=2):
        """Bounded retry so a slow/unavailable network at boot doesn't permanently
        kill the Layer 3 listener for the rest of this process's life the way a
        single failed attach() used to. Runs on a plain background timer thread,
        not on the GUI main thread and not anywhere near thread_manager/sync_engine,
        so it never competes with or delays the core sync engine."""
        if attempt > max_attempts:
            log.error(f"[GUI:BgInit] icl_loader.attach() still failing after {max_attempts} "
                      f"attempts — giving up. Layer 3 will only respond to the local "
                      f"'Start Server' button until the GUI is restarted with Firebase reachable.")
            return

        def _try():
            try:
                ok = core.init_firebase()
            except Exception as e:
                ok = False
                log.error(f"[GUI:BgInit] retry #{attempt}: init_firebase() raised: {e}", exc_info=True)
            if ok:
                self._attach_icl_loader()
            else:
                log.warning(f"[GUI:BgInit] retry #{attempt}: Firebase still not reachable, "
                            f"retrying icl_loader attach in {delay_s}s")
                threading.Timer(delay_s, self._retry_icl_attach, args=(attempt + 1,)).start()

        threading.Timer(delay_s, _try).start()

    # ══════════════════════════════════════════════════════════════════════════
    # TAB — Command Centre (system management: scl + icl, fan-out to selection)
    # ══════════════════════════════════════════════════════════════════════════
    #
    # Everything in this section only ever talks to Firebase via
    # command_center.py (raw firebase_admin reads/writes, independent of
    # sync_engine's wrapped functions) or reads local status the way the
    # rest of gui.py already does. Nothing here touches sync_engine, and
    # nothing here calls thread_manager directly -- sends go through the
    # same System_Commands protocol icl_loader.py / initiator.py already
    # listen on, so a button press behaves identically to a remote send.

    # Heartbeat is written every HEARTBEAT_INTERVAL_SECONDS in initiator.py
    # (currently 20s). A device is treated as stale -- i.e. its layer dots
    # go red instead of trusting the last value they reported -- once its
    # last_ping_timestamp is older than this, even if no new Firebase event
    # ever arrives to tell us so (a killed/crashed initiator never gets the
    # chance to write anything, so nothing will "push" us this information;
    # we have to poll for it -- see _cc_poll_freshness()).
    _CC_STALE_AFTER_SECONDS = 90

    def _tab_command_centre(self, p):
        p.columnconfigure(0, weight=1)

        self._cc_vars = {}             # device_name -> tk.IntVar (checkbox)
        self._cc_layer_dots = {}       # device_name -> {"l1":(canvas,item), "l2":(...), "l3":(...)}
        self._cc_dot_true_color = {}   # device_name -> {"l1"/"l2"/"l3": current target color}, fed by _cc_apply_telemetry
        self._cc_time_lbls = {}        # device_name -> tk.Label (last heartbeat)
        self._cc_status_lbls = {}      # device_name -> tk.Label (last action)
        self._cc_telemetry_cache = {}  # device_name -> last known telemetry dict
        self._cc_last_cmd_status = {}  # device_name -> {"scl": last status seen, "icl": last status seen}
        self._cc_bridge_warned = False  # only log "bridge unavailable" once per outage, not every poll
        self._cc_freshness_job = None

        # v24 -- checkbox-selection persistence + rebuild debounce (fixes
        # "Layer 3 Start sent to the wrong device" bug). See
        # _cc_apply_device_list() and _cc_apply_bridge_state() below.
        self._cc_ever_seen_devices = set()   # device names ever shown, across all rebuilds this session
        self._cc_pending_device_set = None   # devices_now seen on the most recent mismatch, awaiting confirmation
        self._cc_pending_confirm_count = 0   # consecutive polls that agreed devices_now really changed
        self._cc_poll_job = None       # (v23) replaces _cc_listener_handles -- see _cc_bridge_poll_tick
        self._cc_blink_job = None      # single ambient heartbeat-blink ticker for all dots (see _cc_blink_tick)
        self._cc_blink_on = True       # current phase of the ambient blink (alternates every tick)
        self._cc_log_entries = []      # rolling command-result log: dicts {ts, device, action, status, msg}
        self._cc_refresh_inflight = False  # guards against overlapping background telemetry fetches

        # ── Metrics row ──────────────────────────────────────────────
        _bracket(m := _frame(p)); m.pack(fill="x", padx=20, pady=(18, 8))
        mm = tk.Frame(m, bg=BG2); mm.pack(fill="x", padx=14, pady=12)
        self._cc_lbl_l1 = _lbl(mm, "Layer 1 · Initiator: — / —", color=GREEN, font=FH)
        self._cc_lbl_l1.pack(side="left", padx=(0, 20))
        self._cc_lbl_l2 = _lbl(mm, "Layer 2 · GUI: — / —", color=ACCENT, font=FH)
        self._cc_lbl_l2.pack(side="left", padx=(0, 20))
        self._cc_lbl_l3 = _lbl(mm, "Layer 3 · Core Sync: — / —", color=TEAL, font=FH)
        self._cc_lbl_l3.pack(side="left")

        # ── Selection row ────────────────────────────────────────────
        sel = tk.Frame(p, bg=BG); sel.pack(fill="x", padx=20, pady=(0, 8))
        _btn(sel, "Select all", self._cc_select_all).pack(side="left", padx=(0, 6))
        _btn(sel, "Deselect all", self._cc_deselect_all).pack(side="left")
        # NOTE (v21): the old "Auto-refresh: ON/OFF" toggle is gone. Live
        # updates to the device list are policy, not a preference -- the
        # Command Centre is a shared, centralized control surface, so it
        # should never be showing stale data just because someone on one
        # machine happened to click a toggle off. "Refresh list" stays, for
        # the rare case of forcing an out-of-band re-sync, but it no longer
        # blocks the UI while it runs (see _cc_refresh_device_list).
        self._cc_btn_refresh = _btn(sel, "↻ Refresh list", self._cc_refresh_device_list, color=PURPLE)
        self._cc_btn_refresh.pack(side="right")
        self._cc_lbl_live = _lbl(sel, "● LIVE", color=GREEN, font=FS)
        self._cc_lbl_live.pack(side="right", padx=(0, 12))

        # ── Command buttons, grouped into two rows so all 8 stay visible
        # regardless of window width -- a single side="left" row (the
        # old layout) doesn't wrap in Tkinter, so once labels got long
        # enough the tail buttons were silently clipped outside the
        # frame instead of showing up. Row 1 = the five single-layer
        # toggles (on/off, in layer order); Row 2 = the three cascades.
        _bracket(cmds := _frame(p)); cmds.pack(fill="x", padx=20, pady=(0, 8))

        _lbl(cmds, "Layer controls", color=FG2, font=FS).pack(anchor="w", padx=14, pady=(10, 0))
        row_layer = tk.Frame(cmds, bg=BG2); row_layer.pack(fill="x", padx=14, pady=(2, 8))
        _lbl(cmds, "Cascades", color=FG2, font=FS).pack(anchor="w", padx=14)
        row_cascade = tk.Frame(cmds, bg=BG2); row_cascade.pack(fill="x", padx=14, pady=(2, 10))

        for action, meta in ACTIONS.items():
            color = RED if meta["destructive"] else GREEN
            target_row = row_cascade if meta.get("group") == "cascade" else row_layer
            _btn(target_row, meta["label"], lambda a=action: self._cc_send(a), color=color)\
                .pack(side="left", padx=4, pady=4)

        # ── Live server list ─────────────────────────────────────────
        # Source of truth is /System_Telemetry (see command_center.
        # telemetry_snapshot()), NOT Registered_Server_Locations /
        # Online_Servers_Activated -- those only ever get written once
        # Layer 3 starts, which is exactly the bug that made a device
        # invisible here while only its initiator (Layer 1) was running.
        _bracket(list_wrap := _frame(p)); list_wrap.pack(fill="both", expand=True, padx=20, pady=(0, 18))
        hdr = tk.Frame(list_wrap, bg=BG2); hdr.pack(fill="x", padx=14, pady=(10, 2))
        for text, w in [("", 3), ("L1", 4), ("L2", 4), ("L3", 4), ("Server", 26),
                        ("Last heartbeat", 20), ("Last action", 16)]:
            _lbl(hdr, text, color=FG2, font=FS, width=w, anchor="w").pack(side="left")

        self._cc_list_canvas = tk.Canvas(list_wrap, bg=BG2, highlightthickness=0)
        self._cc_list_canvas.pack(side="left", fill="both", expand=True, padx=(14, 0), pady=(0, 10))
        vsb = ttk.Scrollbar(list_wrap, orient="vertical", command=self._cc_list_canvas.yview)
        vsb.pack(side="right", fill="y", pady=(0, 10))
        self._cc_list_canvas.configure(yscrollcommand=vsb.set)
        self._cc_list_inner = tk.Frame(self._cc_list_canvas, bg=BG2)
        self._cc_list_canvas.create_window((0, 0), window=self._cc_list_inner, anchor="nw")
        self._cc_list_inner.bind(
            "<Configure>",
            lambda e: self._cc_list_canvas.configure(scrollregion=self._cc_list_canvas.bbox("all"))
        )

        # ── Command log ──────────────────────────────────────────────
        # This is the answer to "what actually happened when I sent that
        # command" -- every status transition any device reports back
        # (pending -> in_progress -> completed/failed) lands here with its
        # result_msg, not just a colored dot. Centralized on purpose: this
        # is the same feed a future notification channel (e.g. WhatsApp)
        # would subscribe to, so it's kept as one place, not duplicated
        # per-row.
        _bracket(log_wrap := _frame(p)); log_wrap.pack(fill="both", expand=False, padx=20, pady=(0, 18))
        _lbl(log_wrap, "Command Log — response / result for every command sent", color=FG2, font=FS)\
            .pack(anchor="w", padx=14, pady=(10, 2))
        log_inner = tk.Frame(log_wrap, bg=BG3); log_inner.pack(fill="x", padx=14, pady=(0, 10))
        self._cc_log_text = tk.Text(
            log_inner, height=7, bg=BG3, fg=FG, insertbackground=FG,
            relief="flat", font=FL, wrap="none", state="disabled",
        )
        self._cc_log_text.pack(side="left", fill="both", expand=True)
        log_vsb = ttk.Scrollbar(log_inner, orient="vertical", command=self._cc_log_text.yview)
        log_vsb.pack(side="right", fill="y")
        self._cc_log_text.configure(yscrollcommand=log_vsb.set)
        self._cc_log_text.tag_configure("ok", foreground=GREEN)
        self._cc_log_text.tag_configure("bad", foreground=RED)
        self._cc_log_text.tag_configure("mid", foreground=YELLOW)
        self._cc_log_text.tag_configure("dim", foreground=FG2)

        self._cc_refresh_device_list()
        self._cc_poll_freshness()
        self._cc_bridge_poll_tick()  # (v23) self-sustaining poll of Layer 1's IPC bridge -- see method docstring
        self._cc_blink_tick()  # kicks off the ambient heartbeat animation loop (self-sustaining via self.after)

    def _cc_select_all(self):
        for v in self._cc_vars.values():
            v.set(1)

    def _cc_deselect_all(self):
        for v in self._cc_vars.values():
            v.set(0)

    def _cc_refresh_device_list(self):
        """Kick off a background fetch of Layer 1's Command Centre state
        and return immediately -- the actual widget rebuild happens
        later, on the Tk main thread, in _cc_apply_device_list().

        BUGFIX (v21): this used to call command_center.telemetry_snapshot()
        -- a synchronous network round-trip to Firebase -- directly on the
        button-click handler, i.e. on the Tk main thread. Tkinter has
        exactly one thread pumping its event loop, so for however long that
        request took, the ENTIRE GUI froze (window wouldn't repaint, other
        buttons wouldn't respond) -- exactly the "it hangs, then revives,
        then shows the updated list" behavior. Moving the read to a daemon
        thread and marshalling the result back with self.after(0, ...)
        keeps the UI responsive the whole time.

        CHANGED (v23): the source is now Layer 1's local IPC bridge
        (cc_bridge.fetch_state()) instead of a direct Firebase read from
        this process -- see cc_bridge.py / initiator.py for why. This is
        still a background-thread fetch for the same reason as the v21
        fix above: the bridge call is local-loopback and fast, but it's
        still a blocking socket call, so it still doesn't belong on the
        Tk main thread."""
        if self._cc_refresh_inflight:
            log.debug("[GUI:CommandCentre] refresh already in flight — ignoring duplicate request")
            return
        self._cc_refresh_inflight = True
        if hasattr(self, "_cc_btn_refresh"):
            self._cc_btn_refresh.config(state="disabled", text="↻ Refreshing…")
        log.debug("[GUI:CommandCentre] refreshing device list (background)")

        def _worker():
            state = cc_bridge.fetch_state(log=log)
            self.after(0, self._cc_apply_device_list, state or {})

        threading.Thread(target=_worker, daemon=True).start()

    def _cc_apply_device_list(self, state):
        """Runs on the Tk main thread. Rebuilds the checkbox rows from a
        Command Centre state snapshot already fetched off-thread (see
        cc_bridge.py) -- every device that has ever booted its initiator
        shows up here immediately, regardless of whether Layer 2 (GUI) or
        Layer 3 (core sync) are up on it.

        `state` is Layer 1's full snapshot: {device: {"telemetry": {...},
        "current_task": {...}, "gui_control": {...}}}. Row widgets are
        driven off the telemetry slice, same as before; current_task /
        gui_control are used only to seed each device's last-known scl/icl
        status (baseline for _cc_apply_status's change detection) so the
        poll loop doesn't have to guess on its first tick after a rebuild."""
        if hasattr(self, "_cc_btn_refresh"):
            self._cc_btn_refresh.config(state="normal", text="↻ Refresh list")
        self._cc_refresh_inflight = False

        # v24: capture what's checked *before* wiping, so a rebuild (which
        # used to reset every checkbox to unchecked -- the root cause of
        # commands going to the wrong device) carries the selection
        # forward instead of silently dropping it.
        checked_before = {d for d, v in self._cc_vars.items() if v.get() == 1}

        for child in self._cc_list_inner.winfo_children():
            child.destroy()
        self._cc_vars.clear()
        self._cc_layer_dots.clear()
        self._cc_dot_true_color.clear()
        self._cc_time_lbls.clear()
        self._cc_status_lbls.clear()
        self._cc_telemetry_cache.clear()
        self._cc_last_cmd_status.clear()

        state = state or {}
        devices = sorted(state.keys())
        my_name = core.get_device_name()

        for device in devices:
            node = state.get(device) or {}
            data = node.get("telemetry") or {}
            self._cc_telemetry_cache[device] = data

            row = tk.Frame(self._cc_list_inner, bg=BG2)
            row.pack(fill="x", pady=1)

            # v24: restore this device's prior checked state if it had
            # one; otherwise, if this is the very first time we've ever
            # seen this device this session AND it's this machine, default
            # it to checked -- self-targeting is the safe default instead
            # of an unlabeled empty checklist.
            first_seen = device not in self._cc_ever_seen_devices
            self._cc_ever_seen_devices.add(device)
            should_check = (device in checked_before) or (first_seen and device == my_name)
            var = tk.IntVar(value=1 if should_check else 0)
            self._cc_vars[device] = var
            tk.Checkbutton(row, variable=var, bg=BG2, activebackground=BG2,
                           highlightthickness=0, bd=0, width=2).pack(side="left")

            dots = {}
            for key in ("l1", "l2", "l3"):
                cv = tk.Canvas(row, width=16, height=16, bg=BG2, highlightthickness=0)
                cv.pack(side="left", padx=(0, 3))
                item = cv.create_oval(3, 3, 13, 13, fill=BORDER, outline="")
                dots[key] = (cv, item)
            self._cc_layer_dots[device] = dots

            name_txt = device + ("  (this device)" if device == my_name else "")
            name_color = ACCENT if device == my_name else FG
            _lbl(row, name_txt, color=name_color, font=FB, width=26, anchor="w").pack(side="left", padx=(4, 0))

            tlbl = _lbl(row, "—", color=FG2, font=FS, width=20, anchor="w")
            tlbl.pack(side="left")
            self._cc_time_lbls[device] = tlbl

            albl = _lbl(row, "—", color=FG2, font=FS, width=16, anchor="w")
            albl.pack(side="left")
            self._cc_status_lbls[device] = albl

            self._cc_apply_telemetry(device, data)

            # Seed last-seen status baseline silently (no log entries) so
            # the very next poll tick only logs genuinely NEW transitions,
            # not whatever the last command's outcome happened to be.
            scl_status = (node.get("current_task") or {}).get("status")
            icl_status = (node.get("gui_control") or {}).get("status")
            self._cc_last_cmd_status[device] = {"scl": scl_status, "icl": icl_status}
            albl_status = icl_status or scl_status
            if albl_status:
                color = {"pending": YELLOW, "in_progress": ACCENT,
                         "completed": GREEN, "failed": RED}.get(albl_status, FG2)
                try:
                    albl.config(text=albl_status, fg=color)
                except Exception:
                    pass

        total = len(devices)
        l1 = sum(1 for d in devices if self._cc_telemetry_cache[d].get("layer1_initiator_active")
                 and not self._cc_is_stale(self._cc_telemetry_cache[d].get("last_ping_timestamp")))
        l2 = sum(1 for d in devices if self._cc_telemetry_cache[d].get("layer2_gui_running")
                 and not self._cc_is_stale(self._cc_telemetry_cache[d].get("last_ping_timestamp")))
        l3 = sum(1 for d in devices if self._cc_telemetry_cache[d].get("layer3_core_sync_running")
                 and not self._cc_is_stale(self._cc_telemetry_cache[d].get("last_ping_timestamp")))
        self._cc_lbl_l1.config(text=f"Layer 1 · Initiator: {l1} / {total}")
        self._cc_lbl_l2.config(text=f"Layer 2 · GUI: {l2} / {total}")
        self._cc_lbl_l3.config(text=f"Layer 3 · Core Sync: {l3} / {total}")
        # (v23) No listener re-attach step needed here anymore -- the
        # bridge poll loop (_cc_bridge_poll_tick) already runs continuously
        # and will pick up this refreshed device set on its next tick.

    def _cc_is_stale(self, ts_str):
        """True if a device's last heartbeat is old enough that its
        reported layer state should no longer be trusted at face value
        (e.g. the process was killed and never got to report Offline)."""
        if not ts_str:
            return True
        try:
            ts = datetime.datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
            age = (datetime.datetime.now() - ts).total_seconds()
            return age > self._CC_STALE_AFTER_SECONDS
        except Exception:
            return False

    def _cc_layer_color(self, value, stale):
        """Tri-state color for one layer's dot:
          - value is None (field was never reported at all, e.g. an
            older telemetry payload or a device that hasn't sent a full
            heartbeat yet) -> GREY_UNKNOWN. Truly unknown, not "off".
          - heartbeat is stale (device IS registered/known, we just
            haven't heard from it recently enough to trust the last
            value) -> RED. "Registered but inactive."
          - value is present and not stale -> GREEN if truthy, else RED
            (explicitly reported as not running -- still "registered
            but inactive", same color as the stale case by design)."""
        if value is None:
            return GREY_UNKNOWN
        if stale:
            return RED
        return GREEN if value else RED

    def _cc_apply_telemetry(self, device, data):
        """Single place that turns a telemetry dict into the 3 dot
        colors + timestamp label for one row. Used both when the list
        is (re)built and every time a fresh heartbeat event arrives."""
        if device not in self._cc_layer_dots:
            return
        dots = self._cc_layer_dots[device]
        stale = self._cc_is_stale(data.get("last_ping_timestamp"))

        l1_color = self._cc_layer_color(data.get("layer1_initiator_active"), stale)
        l2_color = self._cc_layer_color(data.get("layer2_gui_running"), stale)
        l3_color = self._cc_layer_color(data.get("layer3_core_sync_running"), stale)

        # Record the "true" color for the ambient blink loop (_cc_blink_tick)
        # to animate towards/away from -- this dict is the single source of
        # truth for what color each dot SHOULD be; the blink loop only ever
        # decides how bright to draw it right now.
        self._cc_dot_true_color.setdefault(device, {})
        self._cc_dot_true_color[device]["l1"] = l1_color
        self._cc_dot_true_color[device]["l2"] = l2_color
        self._cc_dot_true_color[device]["l3"] = l3_color

        try:
            dots["l1"][0].itemconfig(dots["l1"][1], fill=l1_color)
            dots["l2"][0].itemconfig(dots["l2"][1], fill=l2_color)
            dots["l3"][0].itemconfig(dots["l3"][1], fill=l3_color)
        except Exception:
            pass  # widget may have been destroyed by a concurrent refresh

        if device in self._cc_time_lbls:
            ts = data.get("last_ping_timestamp", "—")
            try:
                self._cc_time_lbls[device].config(text=ts, fg=(RED if stale else FG2))
            except Exception:
                pass

    # BUGFIX (v21): the old _cc_pulse() only ever fired reactively, inside
    # _cc_on_telemetry_event -- i.e. once per real heartbeat write from a
    # device (HEARTBEAT_INTERVAL_SECONDS in initiator.py, tens of seconds
    # apart). That's why the dots looked steady/static almost all the time
    # with an easy-to-miss 200ms flicker every so often: the animation was
    # accidentally wired to actual network traffic instead of being its
    # own thing. A status light's blink is decorative -- it should read as
    # "alive and being watched", not literally fire one blink per Firebase
    # write. _cc_blink_tick() below is a single self-rescheduling loop,
    # completely decoupled from Firebase: it only ever reads the *last
    # known* color for each dot (self._cc_dot_true_color, refreshed by
    # _cc_apply_telemetry whenever real data does arrive) and alternates
    # between full brightness and a dimmed shade of that same color, at a
    # fixed local cadence -- like a heartbeat monitor, not like a
    # network-activity light.
    _CC_BLINK_INTERVAL_MS = 650
    _CC_BLINK_DIM_MIX = 0.28  # 0 = fully dim (BG2), 1 = full true color

    def _cc_blend(self, hex_color, mix):
        """Blend hex_color towards BG2 by `mix` (1.0 = hex_color as-is)."""
        try:
            r1, g1, b1 = int(hex_color[1:3], 16), int(hex_color[3:5], 16), int(hex_color[5:7], 16)
            r2, g2, b2 = int(BG2[1:3], 16), int(BG2[3:5], 16), int(BG2[5:7], 16)
            r = round(r1 * mix + r2 * (1 - mix))
            g = round(g1 * mix + g2 * (1 - mix))
            b = round(b1 * mix + b2 * (1 - mix))
            return f"#{r:02x}{g:02x}{b:02x}"
        except Exception:
            return hex_color

    def _cc_blink_tick(self):
        """One frame of the ambient heartbeat animation, then reschedules
        itself. Only does work while the Command Centre tab is visible, so
        it costs nothing (not even a no-op after() call worth mentioning)
        while the user is on another tab -- and it's pure local widget
        recoloring, zero Firebase reads, zero effect on Layer 3 throughput."""
        self._cc_blink_on = not self._cc_blink_on
        if self._cc_tab_visible():
            mix = 1.0 if self._cc_blink_on else self._CC_BLINK_DIM_MIX
            for device, dots in self._cc_layer_dots.items():
                true_colors = self._cc_dot_true_color.get(device, {})
                for key in ("l1", "l2", "l3"):
                    color = true_colors.get(key)
                    if not color:
                        continue
                    cv, item = dots[key]
                    try:
                        cv.itemconfig(item, fill=self._cc_blend(color, mix))
                    except Exception:
                        pass  # widget may have been destroyed by a concurrent refresh
        self._cc_blink_job = self.after(self._CC_BLINK_INTERVAL_MS, self._cc_blink_tick)
        if hasattr(self, "_cc_lbl_live"):
            try:
                mix = 1.0 if self._cc_blink_on else self._CC_BLINK_DIM_MIX
                self._cc_lbl_live.config(fg=self._cc_blend(GREEN, mix))
            except Exception:
                pass

    def _cc_poll_freshness(self):
        """Re-evaluates staleness on a timer, not just on Firebase
        writes -- a killed/crashed initiator never gets to write
        anything, so nothing would otherwise tell us its dots should
        have gone red. Only does work while the tab is actually
        visible, and is pure label/dot recoloring (no rebuild, no
        Firebase read), so it stays free of any impact on sync
        throughput."""
        if self._cc_tab_visible():
            for device, data in list(self._cc_telemetry_cache.items()):
                self._cc_apply_telemetry(device, data)
        self._cc_freshness_job = self.after(5000, self._cc_poll_freshness)

    def _cc_tab_visible(self):
        try:
            return self.nb.tab(self.nb.select(), "text") == " Command Centre "
        except Exception:
            return False

    def _on_tab_changed(self, event):
        try:
            self._current_tab_index = self.nb.index(self.nb.select())
        except Exception:
            pass

        if self._cc_tab_visible():
            log.debug("[GUI:CommandCentre] tab shown — polling Layer 1 bridge for fresh data")
            self._cc_force_poll_now()

        # Give the just-selected tab fresh data immediately instead of
        # waiting for the next throttled Firebase tick (up to 0.5s away).
        self._refresh_visible_tab()

    # ── Command Centre live updates (v23) ───────────────────────────────
    # BEFORE: main.py opened up to 3N+1 Firebase listener THREADS while
    # this tab was visible (telemetry + current_task + gui_control per
    # device, plus one telemetry root listener) -- all sharing this
    # process's GIL with the sync_engine worker threads actually moving
    # files. AFTER: main.py opens ZERO Firebase listeners for Command
    # Centre display data. Layer 1 (initiator.py) holds the 2 root
    # listeners instead (see initiator.py's "Command Centre state
    # mirror" section) and this process just polls Layer 1's in-memory
    # snapshot over a cheap local socket (cc_bridge.py) on the same
    # ~1.5s cadence the old freshness poll already used. The only
    # Firebase listener left anywhere in this process is icl_loader's
    # single gui_control listener for THIS device, which has to stay
    # here because it calls thread_manager directly (see icl_loader.py).
    _CC_POLL_INTERVAL_MS = 1500

    def _cc_bridge_poll_tick(self):
        """Self-rescheduling poll loop, started once from
        _tab_command_centre and running for the lifetime of the GUI.
        Only does any work (a background fetch + a UI apply) while the
        Command Centre tab is actually visible -- exactly like
        _cc_poll_freshness -- so it costs nothing while the user is on
        another tab."""
        if self._cc_tab_visible():
            def _worker():
                state = cc_bridge.fetch_state(log=log)
                self.after(0, self._cc_apply_bridge_state, state)
            threading.Thread(target=_worker, daemon=True).start()
        self._cc_poll_job = self.after(self._CC_POLL_INTERVAL_MS, self._cc_bridge_poll_tick)

    def _cc_force_poll_now(self):
        """One-off immediate fetch, used when the tab just became visible
        so switching to Command Centre doesn't wait up to
        _CC_POLL_INTERVAL_MS for its first refresh."""
        def _worker():
            state = cc_bridge.fetch_state(log=log)
            self.after(0, self._cc_apply_bridge_state, state)
        threading.Thread(target=_worker, daemon=True).start()

    def _cc_apply_bridge_state(self, state):
        """Runs on the Tk main thread with whatever cc_bridge.fetch_state()
        returned. None means Layer 1's bridge isn't reachable right now
        (initiator.py not running, network hiccup, or an old install
        without the bridge yet) -- leave the existing display as-is
        rather than blanking it, and log the outage once, not every
        tick."""
        if state is None:
            if not self._cc_bridge_warned:
                log.warning("[GUI:CommandCentre] Layer 1 bridge unavailable — "
                            "Command Centre data may be stale until it reconnects")
                self._cc_bridge_warned = True
            return
        self._cc_bridge_warned = False

        devices_now = set(state.keys())
        devices_known = set(self._cc_vars.keys())
        if devices_now != devices_known:
            # v24: don't rebuild on the first sighting of a mismatch --
            # killing/relaunching one device's process (e.g. a shutdown
            # command) makes its telemetry blip in and out of Layer 1's
            # snapshot for a tick or two, and every rebuild used to wipe
            # every checkbox (see _cc_apply_device_list). Require the same
            # new device set to show up on a second consecutive poll
            # (~1.5s later, same tick this already runs on -- no new
            # timer) before treating it as a real, confirmed change.
            if devices_now == self._cc_pending_device_set:
                self._cc_pending_confirm_count += 1
            else:
                self._cc_pending_device_set = devices_now
                self._cc_pending_confirm_count = 1

            if self._cc_pending_confirm_count < 2:
                log.debug(f"[GUI:CommandCentre] device set mismatch seen once "
                          f"({len(devices_known)} -> {len(devices_now)}) — awaiting confirmation")
                return

            log.info(f"[GUI:CommandCentre] device set changed — auto-refreshing list "
                     f"({len(devices_known)} -> {len(devices_now)})")
            self._cc_apply_device_list(state)
            self._cc_pending_device_set = None
            self._cc_pending_confirm_count = 0
            return
        else:
            # Matches what we already have -- clear any stale pending
            # mismatch so a future real change starts its confirmation
            # count fresh instead of inheriting an old one.
            self._cc_pending_device_set = None
            self._cc_pending_confirm_count = 0

        for device, node in state.items():
            tel = node.get("telemetry") or {}
            if tel:
                self._cc_telemetry_cache[device] = tel
                self._cc_apply_telemetry(device, tel)
            self._cc_apply_status(device, node.get("current_task"), "scl")
            self._cc_apply_status(device, node.get("gui_control"), "icl")

    def _cc_apply_status(self, device, data, level="?"):
        """Update one device's status label + (only on an actual change)
        append a line to the Command Log. Replaces the old
        _cc_on_status_event Firebase callback -- same visual result
        (status label color + Command Log entry per pending -> in_progress
        -> completed/failed transition), just driven by comparing this
        poll's value against the last one seen instead of a push
        notification. The full result_msg still lands in the Command Log,
        not just a bare status word -- see _tab_command_centre docstring."""
        if device not in self._cc_status_lbls or not isinstance(data, dict) or not data:
            return
        status = data.get("status", "—")
        action = data.get("action", "—")
        msg = data.get("result_msg", "")

        self._cc_last_cmd_status.setdefault(device, {})
        prev = self._cc_last_cmd_status[device].get(level)
        self._cc_last_cmd_status[device][level] = status
        if status == prev:
            return  # no change since last poll -- nothing to update or log

        color = {"pending": YELLOW, "in_progress": ACCENT, "completed": GREEN, "failed": RED}.get(status, FG2)
        try:
            self._cc_status_lbls[device].config(text=status, fg=color)
        except Exception as e:
            log.error(f"[GUI:CommandCentre] status label update failed for {device}: {e}", exc_info=True)

        # Only log terminal states (completed/failed) plus in_progress, to
        # avoid spamming one line per keystroke-equivalent "pending" write;
        # pending is implied by the moment a command is sent (_cc_send
        # already logs "Command '...' sent to N server(s)" in Activity).
        if status in ("completed", "failed", "in_progress"):
            self._cc_log_append(device, action, status, msg, level)

    def _cc_log_append(self, device, action, status, msg, level="?"):
        """Append one line to the Command Log text panel. Kept as plain
        appended lines (not a rebuild) so it stays cheap regardless of how
        many devices are reporting in, and capped so it can't grow
        unbounded over a long-running session."""
        ts = datetime.datetime.now().strftime("%H:%M:%S")
        label = ACTIONS.get(action, {}).get("label", action)
        tag = {"completed": "ok", "failed": "bad", "in_progress": "mid"}.get(status, "dim")
        line = f"[{ts}] {device:<22} {level:<3} {label:<20} -> {status:<11} {msg}\n"
        self._cc_log_entries.append({"ts": ts, "device": device, "action": action, "status": status, "msg": msg})
        self._cc_log_entries = self._cc_log_entries[-500:]
        try:
            self._cc_log_text.config(state="normal")
            self._cc_log_text.insert("end", line, tag)
            # Cap visible lines too, and auto-scroll to the newest entry --
            # this panel is meant to be glanced at live, not scrolled back
            # through by default.
            if int(self._cc_log_text.index("end-1c").split(".")[0]) > 500:
                self._cc_log_text.delete("1.0", "2.0")
            self._cc_log_text.see("end")
            self._cc_log_text.config(state="disabled")
        except Exception as e:
            log.error(f"[GUI:CommandCentre] command log append failed: {e}", exc_info=True)

    def _cc_send(self, action):
        selected = [d for d, v in self._cc_vars.items() if v.get() == 1]
        if not selected:
            messagebox.showinfo("Command Centre", "Select at least one server first.")
            return

        meta = ACTIONS[action]
        # Confirm policy agreed earlier: destructive actions always
        # confirm (even for one device); non-destructive actions only
        # confirm once more than one device is targeted.
        needs_confirm = meta["destructive"] or len(selected) > 1
        if needs_confirm:
            names = ", ".join(selected) if len(selected) <= 5 else f"{len(selected)} servers"
            if not messagebox.askyesno(
                "Confirm command",
                f"Send '{meta['label']}' to {names}?"
            ):
                log.debug(f"[GUI:CommandCentre] send of '{action}' cancelled by user")
                return

        my_name = core.get_device_name()
        try:
            results = command_center.send_command(
                action=action,
                targets=selected,
                my_device_name=my_name,
                issued_by=my_name,
            )
            failed = [d for d, ok in results.items() if not ok]
            if failed:
                messagebox.showwarning(
                    "Command Centre",
                    f"'{meta['label']}' could not be sent to: {', '.join(failed)}\n"
                    f"(Firebase write failed — check connectivity / Debug Log)"
                )
            self._add_activity(f"Command '{meta['label']}' sent to {len(selected)} server(s)")
            log.info(f"[GUI:CommandCentre] '{action}' -> {results}")
            for device, ok in results.items():
                self._cc_log_append(
                    device, action, "pending" if ok else "failed",
                    "Command sent." if ok else "Firebase write failed.",
                    level=meta["level"],
                )
        except Exception as e:
            log.error(f"[GUI:CommandCentre] send_command failed: {e}", exc_info=True)
            messagebox.showerror("Command Centre", f"Failed to send command:\n{e}")

    def _on_close(self):
        log.debug("[GUI:Close] _on_close() invoked")
        act = self._ctrl.close_action()
        if act == "exit":
            self._finish_close(); return
        if act == "wait_again":
            if messagebox.askyesno("Exit", "Still closing. Force stop now and exit?"):
                self._ctrl.click_force()
            return
        if act == "confirm":
            if not messagebox.askyesno("Exit", "Server is running. Stop and exit?"):
                log.debug("[GUI:Close] user cancelled exit while server running")
                return
        # Task 6D-3: the window stays open and live while the stop runs, shows
        # the files left, and exits only when the stop has ended. It never
        # exits in the middle of a drain.
        log.info("[GUI:Close] waiting for the stop to finish before exit")
        self._ctrl.begin_close()
        self._apply_view(self._ctrl.view(self._srv_var.get()))
        self._ensure_stop_tick()

    def _finish_close(self):
        if self._closed:
            return
        self._closed = True
        log.info("[GUI:Close] application closing")
        # v25: flush-on-shutdown (design doc §5.1) — block briefly so the
        # dispatcher thread drains any remaining backlog to disk before the
        # process exits. A normal close must never drop the tail of a burst.
        try:
            log.stop_dispatcher(timeout=5.0)
        except Exception:
            pass
        self.destroy()


def _explorer(path: Path):
    try:
        if sys.platform == "win32":
            os.startfile(str(path))
        elif sys.platform == "darwin":
            subprocess.Popen(["open", str(path)])
        else:
            subprocess.Popen(["xdg-open", str(path)])
    except Exception as e:
        log.error(f"[GUI:Explorer] cannot open {path}: {e}", exc_info=True)
        messagebox.showerror("Open", f"Cannot open:\n{path}\n\n{e}")


def main():
    log.debug("[GUI:Main] main() invoked — constructing App")
    app = App()
    app.mainloop()
    log.debug("[GUI:Main] mainloop exited")


if __name__ == "__main__":
    main()