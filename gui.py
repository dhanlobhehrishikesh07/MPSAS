"""
gui.py
──────
One Click Server – Tkinter GUI  (Phase 1 rewrite)

Fixes vs original:
  1. Registers root and callback with core so Firebase stream events safely
     schedule GUI refreshes via root.after() instead of calling Tkinter
     from a background thread (which causes random crashes).
  2. Removed snap['server_dir'] KeyError — key now exists in core.get_status_snapshot().
  3. _poll_status refreshes dashboard every 2 s so the live Firebase state
     is always visible without needing a manual Refresh click.
  4. Start / Stop wire up core.set_gui_callback and core.set_gui_root once.
  5. threads.thread_manager.start() no longer takes gui_refresh_callback arg
     (callbacks are registered directly with core).
"""

import tkinter as tk
from tkinter import ttk, filedialog, messagebox
import threading
import datetime
import os
import subprocess
import sys
from pathlib import Path

import debug_logger as log
import core
import threads as tm

# ── Palette ────────────────────────────────────────────────────────────────────
BG     = "#0d1117"
BG2    = "#161b22"
BG3    = "#21262d"
BORDER = "#30363d"
FG     = "#e6edf3"
FG2    = "#8b949e"
ACCENT = "#58a6ff"
GREEN  = "#3fb950"
RED    = "#f85149"
YELLOW = "#d29922"
PURPLE = "#bc8cff"
ORANGE = "#ffa657"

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

class App(tk.Tk):

    def __init__(self):
        super().__init__()
        log.section("GUI INIT")
        self.title("One Click Server")
        self.configure(bg=BG)
        self.geometry("1150x780")
        self.minsize(900, 620)

        self._srv_var    = tk.StringVar(value=core.get_device_name())
        self._running    = False
        self._autoscroll = True

        # Register root + callback with core BEFORE Firebase init
        # so stream events can safely schedule GUI refreshes
        core.set_gui_root(self)
        core.set_gui_callback(self._on_firebase_update)

        self._build_header()
        self._build_status_bar()
        self._build_notebook()

        threading.Thread(target=self._bg_firebase_init, daemon=True).start()
        self._poll_log()
        self._poll_status()
        self.protocol("WM_DELETE_WINDOW", self._on_close)
        log.info("GUI ready")

    # ── Firebase stream callback ───────────────────────────────────────────────

    def _on_firebase_update(self):
        """Called via root.after() whenever Firebase stream delivers new data."""
        self._dash_refresh()
        self._refresh_srv_list()

    # ── Header ────────────────────────────────────────────────────────────────

    def _build_header(self):
        h = tk.Frame(self, bg=BG, pady=10)
        h.pack(fill="x", padx=20)
        _lbl(h, "⬡  ONE CLICK SERVER", color=ACCENT, font=FT).pack(side="left")

        r = tk.Frame(h, bg=BG); r.pack(side="right")
        _lbl(r, "Device:", color=FG2, font=FS).pack(side="left", padx=(0, 4))
        _entry(r, width=24, textvariable=self._srv_var).pack(side="left", padx=(0, 10))
        self._btn_start = _btn(r, "▶  Start Server", self._start, color=GREEN)
        self._btn_start.pack(side="left", padx=4)
        self._btn_stop = _btn(r, "■  Stop", self._stop, color=RED)
        self._btn_stop.pack(side="left", padx=4)
        self._btn_stop.config(state="disabled")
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

        for label, builder in [
            (" Dashboard ",  self._tab_dashboard),
            (" Servers ",    self._tab_servers),
            (" Projects ",   self._tab_projects),
            (" Files ",      self._tab_files),
            (" Changes ",    self._tab_changes),
            (" Debug Log ",  self._tab_log),
        ]:
            f = tk.Frame(self.nb, bg=BG2)
            self.nb.add(f, text=label)
            builder(f)

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 1 – Dashboard
    # ══════════════════════════════════════════════════════════════════════════

    def _tab_dashboard(self, p):
        p.columnconfigure(0, weight=1); p.columnconfigure(1, weight=1)
        p.rowconfigure(1, weight=1)

        _lbl(p, "System Overview", font=FH, color=FG)\
            .grid(row=0, column=0, columnspan=2, sticky="w", padx=20, pady=(16, 8))

        sc = _frame(p)
        sc.grid(row=1, column=0, sticky="nsew", padx=(20, 6), pady=(0, 8))
        _lbl(sc, "SERVERS", color=ACCENT, font=FH).pack(anchor="w", padx=14, pady=(12, 4))
        self._d_srv = tk.Text(sc, bg=BG3, fg=FG, font=FB, relief="flat",
                               height=10, state="disabled", wrap="word", padx=8)
        self._d_srv.pack(fill="both", expand=True, padx=14, pady=(0, 14))

        pc = _frame(p)
        pc.grid(row=1, column=1, sticky="nsew", padx=(6, 20), pady=(0, 8))
        _lbl(pc, "PROJECTS", color=ACCENT, font=FH).pack(anchor="w", padx=14, pady=(12, 4))
        self._d_proj = tk.Text(pc, bg=BG3, fg=FG, font=FB, relief="flat",
                                height=10, state="disabled", wrap="word", padx=8)
        self._d_proj.pack(fill="both", expand=True, padx=14, pady=(0, 14))

        ic = _frame(p)
        ic.grid(row=2, column=0, columnspan=2, sticky="ew", padx=20, pady=(0, 8))
        self._d_info = _lbl(ic, "", color=FG2, font=FS)
        self._d_info.pack(anchor="w", padx=14, pady=8)

        _btn(p, "⟳  Refresh", self._dash_refresh)\
            .grid(row=3, column=0, columnspan=2, pady=(0, 14))
        self._dash_refresh()

    def _dash_refresh(self):
        try:
            snap = core.get_status_snapshot()

            def _set(w, txt):
                w.config(state="normal"); w.delete("1.0", "end")
                w.insert("end", txt); w.config(state="disabled")

            srv_txt = ""
            for s in snap["registered"]:
                dot = "●" if s in snap["online"] else "○"
                col = GREEN if s in snap["online"] else FG2
                srv_txt += f"  {dot}  {s}\n"
            _set(self._d_srv, srv_txt or "  (none registered)")

            proj_txt = ""
            for r in snap["projects"]:
                if len(r) >= 3:
                    proj_txt += f"  [{r[0]}] {r[1]}\n       Access: {r[2]}\n\n"
            _set(self._d_proj, proj_txt or "  (no projects)")

            self._d_info.config(
                text=(
                    f"App dir: {snap['app_dir']}   |   "
                    f"Server dir: {snap['server_dir']}   |   "
                    f"Firebase key: {'✓' if snap['key_present'] else '✗ Not found'}"
                )
            )
            self._lbl_fb.config(
                text=f"Firebase: {snap['firebase']}",
                fg=GREEN if "CONNECTED" in snap["firebase"] else YELLOW,
            )
            self._lbl_dir.config(text=f"Dir: {snap['app_dir']}")
        except Exception as e:
            log.error(f"_dash_refresh error: {e}", exc_info=True)

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 2 – Servers
    # ══════════════════════════════════════════════════════════════════════════

    def _tab_servers(self, p):
        p.columnconfigure(0, weight=1)

        c1 = _frame(p); c1.pack(fill="x", padx=20, pady=(18, 8))
        _lbl(c1, "Register a Server Device", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        r1 = tk.Frame(c1, bg=BG2); r1.pack(fill="x", padx=14, pady=(0, 14))
        _lbl(r1, "Device name:").pack(side="left")
        self._e_reg = _entry(r1, width=28)
        self._e_reg.insert(0, core.get_device_name())
        self._e_reg.pack(side="left", padx=8)
        _btn(r1, "Register", self._do_register, color=GREEN).pack(side="left")

        c2 = _frame(p); c2.pack(fill="x", padx=20, pady=(0, 8))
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

        c3 = _frame(p); c3.pack(fill="x", padx=20, pady=(0, 8))
        _lbl(c3, "Portable Transfer  (copy/move Server folder from another device)",
             color=ACCENT, font=FH).pack(anchor="w", padx=14, pady=(12, 6))
        r3 = tk.Frame(c3, bg=BG2); r3.pack(fill="x", padx=14, pady=(0, 14))
        self._e_xfer = _entry(r3, width=42)
        self._e_xfer.pack(side="left", padx=(0, 8))
        _btn(r3, "Browse…", self._browse_xfer).pack(side="left", padx=4)
        self._xfer_mode = tk.StringVar(value="copy")
        for val in ("copy", "move"):
            tk.Radiobutton(r3, text=val.capitalize(), variable=self._xfer_mode,
                           value=val, bg=BG2, fg=FG, selectcolor=BG3,
                           activebackground=BG2, font=FB).pack(side="left", padx=6)
        _btn(r3, "Transfer", self._do_xfer, color=ORANGE).pack(side="left", padx=4)

        c4 = _frame(p); c4.pack(fill="both", expand=True, padx=20, pady=(0, 18))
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
        if not name:
            messagebox.showwarning("Register", "Enter a device name."); return
        try:
            msg = core.register_server(name)
            messagebox.showinfo("Register Server", msg)
            self._refresh_srv_list(); self._dash_refresh()
        except Exception as e:
            log.error(f"_do_register: {e}", exc_info=True)
            messagebox.showerror("Register Server", str(e))

    def _browse_key(self):
        p = filedialog.askopenfilename(title="Select serviceAccountKey.json",
                                        filetypes=[("JSON", "*.json")])
        if p:
            self._e_key.delete(0, "end"); self._e_key.insert(0, p)

    def _load_key(self):
        src_text = self._e_key.get().strip()
        if not src_text: return
        src = Path(src_text)
        if not src.is_file():
            messagebox.showerror("Firebase Key", f"Not a file:\n{src}"); return
        try:
            dest = core.APP_DIR / "serviceAccountKey.json"
            if src.resolve() != dest.resolve():
                import shutil; shutil.copy2(str(src), str(dest))
            ok = core.init_firebase()
            if ok:
                messagebox.showinfo("Firebase", "Connected successfully!")
            else:
                messagebox.showerror("Firebase",
                    f"Connection failed.\n{core._firebase_error}\n\nSee Debug Log.")
            self._update_key_status(); self._dash_refresh()
        except Exception as e:
            log.error(f"_load_key: {e}", exc_info=True)
            messagebox.showerror("Firebase Key", str(e))

    def _update_key_status(self):
        exists = core.FIREBASE_KEY.exists()
        self._lbl_key_status.config(
            text=f"Current: {core.FIREBASE_KEY}  [{'✓ Found' if exists else '✗ Not found'}]",
            fg=GREEN if exists else RED,
        )

    def _browse_xfer(self):
        p = filedialog.askdirectory(title="Select Server folder from source device")
        if p:
            self._e_xfer.delete(0, "end"); self._e_xfer.insert(0, p)

    def _do_xfer(self):
        src = self._e_xfer.get().strip()
        if not src:
            messagebox.showwarning("Transfer", "Select a source folder."); return
        try:
            msg = core.transfer_server(src, self._xfer_mode.get())
            messagebox.showinfo("Transfer", msg)
        except Exception as e:
            messagebox.showerror("Transfer", str(e))

    def _refresh_srv_list(self):
        try:
            for row in self._srv_tree.get_children():
                self._srv_tree.delete(row)
            snap = core.get_status_snapshot()
            for s in snap["registered"]:
                status = "● Online" if s in snap["online"] else "○ Offline"
                self._srv_tree.insert("", "end", values=(s, status))
        except Exception as e:
            log.error(f"_refresh_srv_list: {e}", exc_info=True)

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 3 – Projects
    # ══════════════════════════════════════════════════════════════════════════

    def _tab_projects(self, p):
        p.columnconfigure(0, weight=1)

        c1 = _frame(p); c1.pack(fill="x", padx=20, pady=(18, 8))
        _lbl(c1, "Create New Project", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        fg = tk.Frame(c1, bg=BG2); fg.pack(fill="x", padx=14, pady=(0, 14))
        _lbl(fg, "Project Name:").grid(row=0, column=0, sticky="w", pady=4)
        self._e_pname = _entry(fg, width=30); self._e_pname.grid(row=0, column=1, padx=8, pady=4)
        _lbl(fg, "Allowed Servers\n(comma separated):").grid(row=1, column=0, sticky="w", pady=4)
        self._e_psrvs = _entry(fg, width=30)
        self._e_psrvs.insert(0, core.get_device_name())
        self._e_psrvs.grid(row=1, column=1, padx=8, pady=4)
        _btn(c1, "✦  Create Project", self._do_create_proj, color=GREEN)\
            .pack(anchor="w", padx=14, pady=(0, 14))

        c2 = _frame(p); c2.pack(fill="both", expand=True, padx=20, pady=(0, 18))
        _lbl(c2, "All Projects  (live from Firebase)", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        cols = ("ID", "Name", "Allowed Servers", "Folder")
        self._proj_tree = ttk.Treeview(c2, columns=cols, show="headings", height=8)
        for col, w in zip(cols, [50, 180, 260, 380]):
            self._proj_tree.heading(col, text=col)
            self._proj_tree.column(col, width=w)
        vsb = ttk.Scrollbar(c2, orient="vertical", command=self._proj_tree.yview)
        self._proj_tree.configure(yscrollcommand=vsb.set)
        self._proj_tree.pack(side="left", fill="both", expand=True, padx=(14, 0), pady=(0, 14))
        vsb.pack(side="left", fill="y", pady=(0, 14))
        br = tk.Frame(c2, bg=BG2); br.pack(fill="x", padx=14, pady=(0, 12))
        _btn(br, "⟳ Refresh", self._refresh_proj_list).pack(side="left", padx=4)
        _btn(br, "📂 Open Folder", self._open_proj_folder).pack(side="left", padx=4)
        self._refresh_proj_list()

    def _do_create_proj(self):
        name = self._e_pname.get().strip()
        srvs = [s.strip() for s in self._e_psrvs.get().split(",") if s.strip()]
        if not name:
            messagebox.showwarning("Create Project", "Enter a project name."); return
        try:
            msg = core.register_project(name, srvs)
            messagebox.showinfo("Create Project", msg)
            self._refresh_proj_list(); self._dash_refresh()
        except Exception as e:
            messagebox.showerror("Create Project", str(e))

    def _refresh_proj_list(self):
        try:
            for row in self._proj_tree.get_children():
                self._proj_tree.delete(row)
            for row in core.read_projects():
                if len(row) >= 3:
                    folder = str(core.SERVER_DIR / row[1].strip())
                    self._proj_tree.insert("", "end", values=(row[0], row[1], row[2], folder))
        except Exception as e:
            log.error(f"_refresh_proj_list: {e}", exc_info=True)

    def _open_proj_folder(self):
        sel = self._proj_tree.selection()
        if not sel:
            messagebox.showinfo("Open Folder", "Select a project first."); return
        folder = Path(self._proj_tree.item(sel[0])["values"][3])
        if folder.exists():
            _explorer(folder)
        else:
            messagebox.showwarning("Open Folder", f"Folder not found:\n{folder}")

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 4 – Files
    # ══════════════════════════════════════════════════════════════════════════

    def _tab_files(self, p):
        p.columnconfigure(0, weight=1)

        c1 = _frame(p); c1.pack(fill="x", padx=20, pady=(18, 8))
        _lbl(c1, "Import File into Project", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        fg1 = tk.Frame(c1, bg=BG2); fg1.pack(fill="x", padx=14, pady=(0, 14))
        _lbl(fg1, "File:").grid(row=0, column=0, sticky="w", pady=4)
        self._e_ifile = _entry(fg1, width=44); self._e_ifile.grid(row=0, column=1, padx=8, pady=4)
        _btn(fg1, "Browse…", self._browse_ifile).grid(row=0, column=2, padx=4)
        _lbl(fg1, "Project:").grid(row=1, column=0, sticky="w", pady=4)
        self._cb_iproj = _combo(fg1); self._cb_iproj.grid(row=1, column=1, padx=8, pady=4, sticky="w")
        _lbl(fg1, "Category:").grid(row=2, column=0, sticky="w", pady=4)
        self._cb_icat = _combo(fg1, values=["Images", "Videos", "Audios", "CSV_Tables", "(root)"])
        self._cb_icat.current(0); self._cb_icat.grid(row=2, column=1, padx=8, pady=4, sticky="w")
        _btn(c1, "⬆  Import File", self._do_import_file, color=ACCENT)\
            .pack(anchor="w", padx=14, pady=(0, 14))

        c2 = _frame(p); c2.pack(fill="x", padx=20, pady=(0, 8))
        _lbl(c2, "Import Folder into Project", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        fg2 = tk.Frame(c2, bg=BG2); fg2.pack(fill="x", padx=14, pady=(0, 14))
        _lbl(fg2, "Folder:").grid(row=0, column=0, sticky="w", pady=4)
        self._e_ifolder = _entry(fg2, width=44); self._e_ifolder.grid(row=0, column=1, padx=8, pady=4)
        _btn(fg2, "Browse…", self._browse_ifolder).grid(row=0, column=2, padx=4)
        _lbl(fg2, "Project:").grid(row=1, column=0, sticky="w", pady=4)
        self._cb_fproj = _combo(fg2); self._cb_fproj.grid(row=1, column=1, padx=8, pady=4, sticky="w")
        _lbl(fg2, "Category:").grid(row=2, column=0, sticky="w", pady=4)
        self._cb_fcat = _combo(fg2, values=["Images", "Videos", "Audios", "CSV_Tables", "(root)"])
        self._cb_fcat.current(0); self._cb_fcat.grid(row=2, column=1, padx=8, pady=4, sticky="w")
        _btn(c2, "⬆  Import Folder", self._do_import_folder, color=PURPLE)\
            .pack(anchor="w", padx=14, pady=(0, 14))

        _btn(p, "⟳  Reload Project Lists", self._refresh_file_combos).pack(pady=6)
        self._refresh_file_combos()

    def _refresh_file_combos(self):
        names = [r[1].strip() for r in core.read_projects() if len(r) >= 2]
        for cb in (self._cb_iproj, self._cb_fproj):
            cb["values"] = names
            if names: cb.current(0)

    def _browse_ifile(self):
        p = filedialog.askopenfilename(title="Select file to import")
        if p: self._e_ifile.delete(0, "end"); self._e_ifile.insert(0, p)

    def _browse_ifolder(self):
        p = filedialog.askdirectory(title="Select folder to import")
        if p: self._e_ifolder.delete(0, "end"); self._e_ifolder.insert(0, p)

    def _do_import_file(self):
        src  = self._e_ifile.get().strip()
        proj = self._cb_iproj.get().strip()
        cat  = self._cb_icat.get().replace("(root)", "").strip() or "."
        if not src or not proj:
            messagebox.showwarning("Import", "Select a file and project."); return
        msg = core.import_file_to_project(src, proj, cat)
        messagebox.showinfo("Import File", msg)

    def _do_import_folder(self):
        src  = self._e_ifolder.get().strip()
        proj = self._cb_fproj.get().strip()
        cat  = self._cb_fcat.get().replace("(root)", "").strip() or "."
        if not src or not proj:
            messagebox.showwarning("Import", "Select a folder and project."); return
        msg = core.import_folder_to_project(src, proj, cat)
        messagebox.showinfo("Import Folder", msg)

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 5 – Changes
    # ══════════════════════════════════════════════════════════════════════════

    def _tab_changes(self, p):
        p.columnconfigure(0, weight=1)

        c1 = _frame(p); c1.pack(fill="x", padx=20, pady=(18, 8))
        _lbl(c1, "Record a Data Change", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        fg = tk.Frame(c1, bg=BG2); fg.pack(fill="x", padx=14, pady=(0, 14))
        fields = [
            ("Project",         "_chg_proj",  "combo"),
            ("Operation",       "_chg_op",    "combo_ops"),
            ("Table",           "_chg_table", "entry"),
            ("Row ID",          "_chg_rowid", "entry"),
            ("Payload (JSON)",  "_chg_pay",   "entry_wide"),
            ("Applied By",      "_chg_by",    "entry"),
        ]
        for i, (label, attr, wtype) in enumerate(fields):
            _lbl(fg, f"{label}:").grid(row=i, column=0, sticky="w", pady=3)
            if wtype == "combo":
                w = _combo(fg); w.grid(row=i, column=1, padx=8, pady=3, sticky="w")
            elif wtype == "combo_ops":
                w = _combo(fg, values=["INSERT", "UPDATE", "DELETE"])
                w.current(0); w.grid(row=i, column=1, padx=8, pady=3, sticky="w")
            elif wtype == "entry_wide":
                w = _entry(fg, width=44); w.grid(row=i, column=1, padx=8, pady=3, sticky="w")
            else:
                w = _entry(fg); w.grid(row=i, column=1, padx=8, pady=3, sticky="w")
            setattr(self, attr, w)
        self._chg_by.insert(0, core.get_device_name())
        _btn(c1, "⚡  Record Change", self._do_record_chg, color=YELLOW)\
            .pack(anchor="w", padx=14, pady=(0, 14))

        c2 = _frame(p); c2.pack(fill="x", padx=20, pady=(0, 8))
        _lbl(c2, "Apply Pending Changes for This Server", color=ACCENT, font=FH)\
            .pack(anchor="w", padx=14, pady=(12, 6))
        r2 = tk.Frame(c2, bg=BG2); r2.pack(fill="x", padx=14, pady=(0, 14))
        _lbl(r2, "Server:").pack(side="left")
        self._e_apply = _entry(r2, width=22)
        self._e_apply.insert(0, core.get_device_name())
        self._e_apply.pack(side="left", padx=8)
        _btn(r2, "Apply Now", self._do_apply, color=GREEN).pack(side="left")

        c3 = _frame(p); c3.pack(fill="both", expand=True, padx=20, pady=(0, 18))
        _lbl(c3, "Change Queue", color=ACCENT, font=FH).pack(anchor="w", padx=14, pady=(12, 6))
        cols = ("Timestamp", "Project", "Op", "Table", "Row ID", "By", "Status")
        self._chg_tree = ttk.Treeview(c3, columns=cols, show="headings", height=6)
        for col, w in zip(cols, [140, 110, 70, 100, 80, 100, 90]):
            self._chg_tree.heading(col, text=col); self._chg_tree.column(col, width=w)
        vsb = ttk.Scrollbar(c3, orient="vertical", command=self._chg_tree.yview)
        self._chg_tree.configure(yscrollcommand=vsb.set)
        self._chg_tree.pack(side="left", fill="both", expand=True, padx=(14, 0), pady=(0, 14))
        vsb.pack(side="left", fill="y", pady=(0, 14))
        _btn(c3, "⟳ Reload Queue", self._refresh_queue)\
            .pack(anchor="e", padx=14, pady=(0, 12))
        self._refresh_chg_combos()

    def _refresh_chg_combos(self):
        names = [r[1].strip() for r in core.read_projects() if len(r) >= 2]
        self._chg_proj["values"] = names
        if names: self._chg_proj.current(0)

    def _do_record_chg(self):
        import json as _j
        proj  = self._chg_proj.get().strip()
        op    = self._chg_op.get().strip()
        table = self._chg_table.get().strip()
        rid   = self._chg_rowid.get().strip()
        pay   = self._chg_pay.get().strip() or "{}"
        by    = self._chg_by.get().strip()
        if not all([proj, op, table, rid]):
            messagebox.showwarning("Record Change", "Fill all required fields."); return
        try:
            payload = _j.loads(pay)
        except Exception:
            messagebox.showerror("Record Change", "Payload is not valid JSON."); return
        msg = core.record_change(proj, op, table, rid, payload, by)
        messagebox.showinfo("Record Change", msg)
        self._refresh_queue()

    def _do_apply(self):
        name = self._e_apply.get().strip()
        if not name:
            messagebox.showwarning("Apply", "Enter a server name."); return
        msg = core.apply_pending_changes(name)
        messagebox.showinfo("Apply Changes", msg)
        self._refresh_queue()

    def _refresh_queue(self):
        import csv
        try:
            for row in self._chg_tree.get_children():
                self._chg_tree.delete(row)
            cd = core.OFFLINE_TO_CHANGE
            if not cd.exists(): return
            for csv_path in sorted(cd.glob("*_changes.csv")):
                try:
                    with open(csv_path, newline="", encoding="utf-8") as f:
                        for row in csv.DictReader(f):
                            self._chg_tree.insert("", "end", values=(
                                row.get("timestamp", ""), row.get("project", ""),
                                row.get("operation", ""), row.get("table", ""),
                                row.get("row_id", ""), row.get("applied_by", ""),
                                row.get("status", ""),
                            ))
                except Exception as e:
                    log.error(f"Reading {csv_path}: {e}")
        except Exception as e:
            log.error(f"_refresh_queue: {e}", exc_info=True)

    # ══════════════════════════════════════════════════════════════════════════
    # TAB 6 – Debug Log
    # ══════════════════════════════════════════════════════════════════════════

    def _tab_log(self, p):
        p.rowconfigure(1, weight=1); p.columnconfigure(0, weight=1)

        tb = tk.Frame(p, bg=BG2); tb.grid(row=0, column=0, sticky="ew")
        _lbl(tb, "  Live Debug Console", color=ACCENT, font=FH).pack(side="left", padx=8, pady=8)

        self._log_filter = tk.StringVar(value="ALL")
        for lvl, col in [("ALL", FG2), ("DEBUG", ACCENT), ("INFO", GREEN),
                          ("WARNING", YELLOW), ("ERROR", RED)]:
            tk.Radiobutton(tb, text=lvl, variable=self._log_filter, value=lvl,
                           command=self._refilter_log,
                           bg=BG2, fg=col, selectcolor=BG3,
                           activebackground=BG2, font=FS).pack(side="left", padx=4)

        _btn(tb, "🗑 Clear", self._clear_log, color=BG3).pack(side="right", padx=8)
        _btn(tb, "📄 Open File", self._open_log_file).pack(side="right", padx=4)
        _btn(tb, "↕ Auto-scroll", self._toggle_scroll, color=BG3).pack(side="right", padx=4)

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
        self._log_entries.append((level, msg))
        if len(self._log_entries) > 5000:
            self._log_entries = self._log_entries[-4000:]
        filt = self._log_filter.get()
        if filt != "ALL" and level != filt:
            return
        self._log_txt.config(state="normal")
        self._log_txt.insert("end", msg + "\n", level)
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
        _explorer(log.LOG_FILE)

    # ── Polling ───────────────────────────────────────────────────────────────

    def _poll_log(self):
        try:
            while True:
                e = log.log_queue.get_nowait()
                self._append_log_entry(e["level"], e["msg"])
        except Exception:
            pass
        self.after(150, self._poll_log)

    def _poll_status(self):
        self._lbl_time.config(text=datetime.datetime.now().strftime("%H:%M:%S"))
        if self._running:
            self._lbl_srv.config(text=f"● ONLINE  {self._srv_var.get()}", fg=GREEN)
            # Refresh dashboard on every tick so live Firebase state is always visible
            self._dash_refresh()
        else:
            self._lbl_srv.config(text="○  OFFLINE", fg=RED)
        self.after(2000, self._poll_status)

    # ── Server start / stop ───────────────────────────────────────────────────

    def _start(self):
        name = self._srv_var.get().strip()
        if not name:
            messagebox.showwarning("Start", "Enter a device name."); return
        if self._running: return
        try:
            core.ensure_dirs()
            core.register_server(name)
            core.mark_online(name)
            # Note: gui callback already registered with core in __init__
            tm.thread_manager.start(name)
            self._running = True
            self._btn_start.config(state="disabled")
            self._btn_stop.config(state="normal")
            log.info(f"Server '{name}' started")
            self._dash_refresh(); self._refresh_srv_list()
        except Exception as e:
            log.error(f"_start: {e}", exc_info=True)
            messagebox.showerror("Start Server", str(e))

    def _stop(self):
        name = self._srv_var.get().strip()
        try:
            tm.thread_manager.stop()
            core.mark_offline(name)
            self._running = False
            self._btn_start.config(state="normal")
            self._btn_stop.config(state="disabled")
            log.info(f"Server '{name}' stopped")
            self._dash_refresh(); self._refresh_srv_list()
        except Exception as e:
            log.error(f"_stop: {e}", exc_info=True)

    # ── Firebase background init ──────────────────────────────────────────────

    def _bg_firebase_init(self):
        log.debug("Background Firebase init started")
        core.init_firebase()
        self.after(0, self._dash_refresh)
        self.after(0, self._update_key_status)

    # ── Close ─────────────────────────────────────────────────────────────────

    def _on_close(self):
        if self._running:
            if not messagebox.askyesno("Exit", "Server is running. Stop and exit?"):
                return
            self._stop()
        log.info("Application closing"); self.destroy()


# ── Platform file/folder opener ───────────────────────────────────────────────

def _explorer(path: Path):
    try:
        if sys.platform == "win32":
            os.startfile(str(path))
        elif sys.platform == "darwin":
            subprocess.Popen(["open", str(path)])
        else:
            subprocess.Popen(["xdg-open", str(path)])
    except Exception as e:
        messagebox.showerror("Open", f"Cannot open:\n{path}\n\n{e}")


def main():
    app = App()
    app.mainloop()


if __name__ == "__main__":
    main()
