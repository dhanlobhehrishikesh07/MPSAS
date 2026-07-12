"""
gui/app.py
──────────
MPSAS — PySide6 GUI (v23)

Same tab structure and behavior as v22, rebuilt on Qt's model/view
architecture so tab switches and Command Centre / Sync refreshes no
longer freeze the window. sync_engine, core.py, threads.py, icl_loader.py,
system_actions.py, command_center.py and every icl_handlers/scl_handlers
file are UNCHANGED — this package only replaces how the existing backend
APIs get drawn on screen.
"""
import sys
import threading

from PySide6 import QtCore, QtGui, QtWidgets

import debug_logger as log
import core
import threads as tm
import command_center       # noqa: F401 — imported for parity/side effects, used inside tabs
import icl_loader

from . import theme
from .bridge import TkCompatScheduler
from .tabs.dashboard import DashboardTab
from .tabs.servers import ServersTab
from .tabs.projects import ProjectsTab
from .tabs.sync_tab import SyncTab
from .tabs.command_centre import CommandCentreTab
from .tabs.debug_log import DebugLogTab

APP_VERSION = "v23"

# Tabs whose data only exists once the core sync engine (Layer 3) is
# actually running — same gating rule as v22.
GATED_TAB_TITLES = {" Servers ", " Projects ", " Sync "}


class App(QtWidgets.QMainWindow):
    def __init__(self):
        super().__init__()
        log.section(f"GUI INIT  ({APP_VERSION})")
        self.setWindowTitle(f"MPSAS {APP_VERSION} — Multi-Portable Server System & Architecture")
        self.resize(1280, 860)
        self.setStyleSheet(theme.STYLESHEET)

        self.scheduler = TkCompatScheduler()   # provides .after(ms, cb) — see bridge.py
        self._running = False
        self._tab_avail_tick = 0

        core.set_gui_root(self)                # App exposes .after() below, delegating to scheduler
        core.set_gui_callback(self._on_firebase_update)

        self._build_header()
        self._build_tabs()
        self.statusBar().setSizeGripEnabled(False)
        self._build_status_bar()

        self._time_timer = QtCore.QTimer(self)
        self._time_timer.timeout.connect(self._tick_status)
        self._time_timer.start(1000)
        self._tick_status()

        threading.Thread(target=self._bg_firebase_init, daemon=True).start()

        log.info(f"[GUI:Init] GUI ready  ({APP_VERSION})")

        if "--auto-start" in sys.argv:
            self.after(1000, self._start)

    # Tkinter-compatible .after(), required by sync_engine/state.py's
    # _fire_gui_update() (core.set_gui_root(self) contract — see bridge.py).
    def after(self, delay_ms, callback, *args):
        self.scheduler.after(delay_ms, callback, *args)

    # ── Header ───────────────────────────────────────────────────
    def _build_header(self):
        header = QtWidgets.QWidget()
        h = QtWidgets.QHBoxLayout(header)
        h.setContentsMargins(20, 10, 20, 10)

        brand_col = QtWidgets.QVBoxLayout()
        brand = QtWidgets.QLabel("⬡  MPSAS  ·  Multi-Portable Server System & Architecture")
        brand.setProperty("role", "brand")
        version = QtWidgets.QLabel(APP_VERSION)
        version.setProperty("role", "dim")
        brand_col.addWidget(brand)
        brand_col.addWidget(version)
        h.addLayout(brand_col)
        h.addStretch(1)

        h.addWidget(QtWidgets.QLabel("Device:"))
        self._e_device = QtWidgets.QLineEdit(core.get_device_name())
        self._e_device.setFixedWidth(220)
        h.addWidget(self._e_device)

        self._btn_start = QtWidgets.QPushButton("▶  Start Server")
        self._btn_start.setProperty("variant", "teal")
        self._btn_start.clicked.connect(lambda _checked=False: self._start())
        h.addWidget(self._btn_start)

        self._btn_stop = QtWidgets.QPushButton("■  Stop")
        self._btn_stop.setProperty("variant", "red")
        self._btn_stop.setEnabled(False)
        self._btn_stop.clicked.connect(lambda _checked=False: self._stop())
        h.addWidget(self._btn_stop)

        self.setMenuWidget(header)

    # ── Status bar ───────────────────────────────────────────────
    def _build_status_bar(self):
        sb = self.statusBar()
        self._lbl_srv = QtWidgets.QLabel("○  OFFLINE")
        self._lbl_srv.setStyleSheet(f"color:{theme.RED};")
        self._lbl_fb = QtWidgets.QLabel("Firebase: —")
        self._lbl_sync = QtWidgets.QLabel("Sync: —")
        self._lbl_dir = QtWidgets.QLabel("")
        self._lbl_time = QtWidgets.QLabel("")
        for w in (self._lbl_srv, self._lbl_fb, self._lbl_sync, self._lbl_dir):
            sb.addWidget(w)
        sb.addPermanentWidget(self._lbl_time)

    def _tick_status(self):
        import datetime
        self._lbl_time.setText(datetime.datetime.now().strftime("%H:%M:%S"))
        if self._running:
            self._lbl_srv.setText(f"● ONLINE  {self._e_device.text()}")
            self._lbl_srv.setStyleSheet(f"color:{theme.GREEN};")
            self.dashboard.refresh()
        else:
            self._lbl_srv.setText("○  OFFLINE")
            self._lbl_srv.setStyleSheet(f"color:{theme.RED};")
        # BUGFIX (v23.3, Issue 5): this timer's only real job is the on-screen
        # clock (cheap, no I/O). _update_tab_availability() calls
        # thread_manager.is_running(), which logs [ThreadManager:IsRunning]
        # on every call -- riding along on this 1s tick unconditionally was
        # the source of the continuous ~1/sec log spam (unrelated to the 20s
        # heartbeat or Command Centre's own 5s freshness timer). Throttled to
        # every 5th tick here as a periodic safety net for state changes
        # triggered remotely (which don't go through _start()/_stop() below);
        # local Start/Stop already call it directly for instant feedback.
        self._tab_avail_tick = (self._tab_avail_tick + 1) % 5
        if self._tab_avail_tick == 0:
            self._update_tab_availability()

    def set_status_firebase(self, text):
        self._lbl_fb.setText(f"Firebase: {text}")

    def set_status_dir(self, text):
        self._lbl_dir.setText(f"Dir: {text}")

    def set_status_sync(self, text, ok):
        self._lbl_sync.setText(f"Sync: {text}")
        self._lbl_sync.setStyleSheet(f"color:{theme.GREEN if ok else theme.FG2};")

    # ── Tabs ─────────────────────────────────────────────────────
    def _build_tabs(self):
        self.tabs = QtWidgets.QTabWidget()
        self.setCentralWidget(self.tabs)

        self.dashboard = DashboardTab(self)
        self.servers_tab = ServersTab(self)
        self.projects_tab = ProjectsTab(self)
        self.sync_tab = SyncTab(self)
        self.command_centre_tab = CommandCentreTab(self)
        self.debug_log_tab = DebugLogTab(self)

        self._tab_order = [
            (" Dashboard ", self.dashboard),
            (" Servers ", self.servers_tab),
            (" Projects ", self.projects_tab),
            (" Sync ", self.sync_tab),
            (" Command Centre ", self.command_centre_tab),
            (" Debug Log ", self.debug_log_tab),
        ]
        for title, widget in self._tab_order:
            self.tabs.addTab(widget, title)

        self._gated_indices = [i for i, (t, _) in enumerate(self._tab_order) if t in GATED_TAB_TITLES]
        self.tabs.currentChanged.connect(self._on_tab_changed)

    def is_tab_visible(self, widget) -> bool:
        return self.tabs.currentWidget() is widget

    def _on_tab_changed(self, index):
        if self.tabs.widget(index) is self.command_centre_tab:
            self.command_centre_tab.on_shown()
        else:
            self.command_centre_tab.on_hidden()
        self._refresh_visible_tab()

    def _refresh_visible_tab(self):
        current = self.tabs.currentWidget()
        if current is self.servers_tab:
            self.servers_tab.refresh()
        elif current is self.projects_tab:
            self.projects_tab.refresh()
        elif current is self.sync_tab:
            self.sync_tab.refresh_transfers()

    def _update_tab_availability(self):
        try:
            is_running = tm.thread_manager.is_running()
        except Exception:
            is_running = False
        for idx in self._gated_indices:
            enabled = self.tabs.isTabEnabled(idx)
            if enabled == is_running:
                continue
            if not is_running and self.tabs.currentIndex() == idx:
                dash_idx = self._tab_order_index(" Dashboard ")
                self.tabs.setCurrentIndex(dash_idx)
            self.tabs.setTabEnabled(idx, is_running)

    def _tab_order_index(self, title):
        for i, (t, _) in enumerate(self._tab_order):
            if t == title:
                return i
        return 0

    # ── Firebase update callback (called via sync_engine's
    # _fire_gui_update() -> core.set_gui_callback(self._on_firebase_update),
    # already throttled to >=0.5s between calls inside sync_engine/state.py —
    # unchanged) ─────────────────────────────────────────────────
    def _on_firebase_update(self):
        log.debug("[GUI:FirebaseUpdate] refresh triggered by Firebase stream callback")
        self.dashboard.refresh()
        self._refresh_visible_tab()

    # ── Start / Stop ─────────────────────────────────────────────
    def _start(self):
        name = self._e_device.text().strip()
        if not name:
            QtWidgets.QMessageBox.warning(self, "Start", "Enter a device name.")
            return
        if self._running:
            return
        try:
            core.ensure_dirs()
            core.register_server(name)
            core.mark_online(name)
            tm.thread_manager.start(name)
            self._running = True
            self._btn_start.setEnabled(False)
            self._btn_stop.setEnabled(True)
            self._update_tab_availability()
            log.info(f"[GUI:Start] server '{name}' started  [{APP_VERSION}]")
            self.dashboard.refresh()
            self.servers_tab.refresh()
            self.dashboard.add_activity(f"Server started: {name}")
        except Exception as e:
            log.error(f"[GUI:Start] _start failed for '{name}': {e}", exc_info=True)
            QtWidgets.QMessageBox.critical(self, "Start Server", str(e))

    def _stop(self):
        name = self._e_device.text().strip()
        try:
            tm.thread_manager.stop()
            core.mark_offline(name)
            self._running = False
            self._btn_start.setEnabled(True)
            self._btn_stop.setEnabled(False)
            self._update_tab_availability()
            log.info(f"[GUI:Stop] server '{name}' stopped")
            self.dashboard.refresh()
            self.servers_tab.refresh()
            self.dashboard.add_activity(f"Server stopped: {name}")
        except Exception as e:
            log.error(f"[GUI:Stop] _stop failed for '{name}': {e}", exc_info=True)

    # ── Firebase / ICL bootstrap (unchanged sequencing from v22 —
    # see the long rationale in the old gui.py: icl_loader.attach() needs
    # firebase_admin already initialized, so it happens here, after
    # init_firebase() succeeds, on a background daemon thread, never on
    # the GUI thread and never on any sync_engine thread) ───────────
    def _bg_firebase_init(self):
        log.debug("[GUI:BgInit] background Firebase init started")
        ok = False
        try:
            ok = core.init_firebase()
            log.info(f"[GUI:BgInit] init_firebase() result={ok}")
        except Exception as e:
            log.error(f"[GUI:BgInit] init_firebase() raised: {e}", exc_info=True)
        self.after(0, self.dashboard.refresh)
        self.after(0, self.servers_tab._update_key_status)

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

    # ── Close ────────────────────────────────────────────────────
    def closeEvent(self, event: QtGui.QCloseEvent):
        if self._running:
            reply = QtWidgets.QMessageBox.question(
                self, "Exit", "Server is running. Stop and exit?")
            if reply != QtWidgets.QMessageBox.Yes:
                event.ignore()
                return
            self._stop()
        log.info("[GUI:Close] application closing")
        event.accept()


def main():
    log.debug("[GUI:Main] main() invoked — constructing App")
    QtWidgets.QApplication.setAttribute(QtCore.Qt.AA_EnableHighDpiScaling, True)
    app = QtWidgets.QApplication(sys.argv)
    app.setStyle("Fusion")
    window = App()
    window.showMaximized()
    exit_code = app.exec()
    log.debug("[GUI:Main] event loop exited")
    sys.exit(exit_code)
