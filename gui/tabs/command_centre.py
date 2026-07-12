"""
gui/tabs/command_centre.py

This tab was the OTHER big freeze source in v22: _cc_apply_device_list()
destroyed and rebuilt every device row (checkbox + 3 Canvas ovals + 3
Labels, all real Tk widgets) on every telemetry refresh — including the
root-level "any device changed" listener firing.

Fix: DeviceTableModel (gui/models.py) + LedDotDelegate/ColoredTextDelegate
(gui/widgets.py). The device list is now one QTableView backed by a model;
a refresh either (a) patches values in place and repaints, when the set of
devices hasn't changed — the overwhelming majority of ticks — or (b) does
a real add/remove only when a device actually joins/leaves. No widget is
ever created or destroyed on a routine refresh.

Everything else — which Firebase paths get read/written, the throttling
rules, the staleness/heartbeat logic, the confirm-before-destructive-send
policy — is an unchanged port of v22's behavior.
"""
import datetime
import threading

from PySide6 import QtCore, QtWidgets
from firebase_admin import db

import command_center
import debug_logger as log
from system_actions import ACTIONS

import core

from .. import theme, widgets
from ..bridge import run_bg
from ..models import DeviceTableModel, COL_CHECK, COL_L1, COL_L2, COL_L3, COL_NAME, COL_HB, COL_ACTION
from ..widgets import LedDotDelegate, ColoredTextDelegate

_CC_STALE_AFTER_SECONDS = 90
_CC_BLINK_INTERVAL_MS = 650
_CC_BLINK_DIM_MIX = 0.28


def _blend(hex_color, mix, bg=theme.BG2):
    try:
        r1, g1, b1 = int(hex_color[1:3], 16), int(hex_color[3:5], 16), int(hex_color[5:7], 16)
        r2, g2, b2 = int(bg[1:3], 16), int(bg[3:5], 16), int(bg[5:7], 16)
        r = round(r1 * mix + r2 * (1 - mix))
        g = round(g1 * mix + g2 * (1 - mix))
        b = round(b1 * mix + b2 * (1 - mix))
        return f"#{r:02x}{g:02x}{b:02x}"
    except Exception:
        return hex_color


class CommandCentreTab(QtWidgets.QWidget):
    def __init__(self, app):
        super().__init__()
        self.app = app
        self._telemetry_cache: dict[str, dict] = {}
        self._true_color: dict[str, dict[str, str]] = {}
        self._listener_handles = []
        self._blink_on = True
        self._refresh_inflight = False
        self._cc_log_entries = []
        self._attach_generation = 0
        self._build()

        self._blink_timer = QtCore.QTimer(self)
        self._blink_timer.timeout.connect(self._blink_tick)
        self._blink_timer.start(_CC_BLINK_INTERVAL_MS)

        self._freshness_timer = QtCore.QTimer(self)
        self._freshness_timer.timeout.connect(self._poll_freshness)
        self._freshness_timer.start(5000)

        self.refresh_device_list()

    # ── UI build ─────────────────────────────────────────────────
    def _build(self):
        root = QtWidgets.QVBoxLayout(self)
        root.setContentsMargins(20, 16, 20, 12)
        root.setSpacing(10)

        metrics_panel = widgets.panel()
        mrow = QtWidgets.QHBoxLayout()
        self._lbl_l1 = QtWidgets.QLabel("Layer 1 · Initiator: — / —")
        self._lbl_l1.setStyleSheet(f"color:{theme.GREEN}; font-weight:bold;")
        self._lbl_l2 = QtWidgets.QLabel("Layer 2 · GUI: — / —")
        self._lbl_l2.setStyleSheet(f"color:{theme.ACCENT}; font-weight:bold;")
        self._lbl_l3 = QtWidgets.QLabel("Layer 3 · Core Sync: — / —")
        self._lbl_l3.setStyleSheet(f"color:{theme.TEAL}; font-weight:bold;")
        for w in (self._lbl_l1, self._lbl_l2, self._lbl_l3):
            mrow.addWidget(w)
            mrow.addSpacing(16)
        mrow.addStretch(1)
        metrics_panel.layout().addLayout(mrow)
        root.addWidget(metrics_panel)

        sel_row = QtWidgets.QHBoxLayout()
        sel_row.addWidget(widgets.button("Select all", lambda: self._model.select_all(True), "ghost"))
        sel_row.addWidget(widgets.button("Deselect all", lambda: self._model.select_all(False), "ghost"))
        sel_row.addStretch(1)
        self._lbl_live = QtWidgets.QLabel("● LIVE")
        self._lbl_live.setStyleSheet(f"color:{theme.GREEN};")
        sel_row.addWidget(self._lbl_live)
        self._btn_refresh = widgets.button("↻ Refresh list", self.refresh_device_list, "purple")
        sel_row.addWidget(self._btn_refresh)
        root.addLayout(sel_row)

        cmds_panel = widgets.panel()
        cmds_panel.layout().addWidget(widgets.dim_label("Layer controls"))
        row_layer = QtWidgets.QHBoxLayout()
        cmds_panel.layout().addLayout(row_layer)
        cmds_panel.layout().addWidget(widgets.dim_label("Cascades"))
        row_cascade = QtWidgets.QHBoxLayout()
        cmds_panel.layout().addLayout(row_cascade)
        for action, meta in ACTIONS.items():
            variant = "red" if meta["destructive"] else None
            target = row_cascade if meta.get("group") == "cascade" else row_layer
            target.addWidget(widgets.button(meta["label"], lambda a=action: self._send(a), variant))
        row_layer.addStretch(1)
        row_cascade.addStretch(1)
        root.addWidget(cmds_panel)

        list_panel = widgets.panel("Live server list  (source: /System_Telemetry)")
        self._model = DeviceTableModel()
        self._view = widgets.make_table_view(self._model)
        # BUGFIX (v23.3, Issue 2): make_table_view() sets NoEditTriggers so
        # double-clicking a cell never opens a text editor -- but Qt's
        # built-in checkbox-toggle-on-click also normally rides through that
        # same edit-trigger-gated codepath (QAbstractItemView::edit()), so
        # NoEditTriggers silently disabled the checkbox too, even though
        # flags()/data()/setData() were all individually correct (which is
        # why code review alone didn't find it). Handling the click directly
        # via the view's `clicked` signal -- which fires on every cell click
        # regardless of edit triggers -- sidesteps that codepath entirely.
        self._view.clicked.connect(self._on_device_view_clicked)
        self._view.setItemDelegateForColumn(COL_L1, LedDotDelegate(self._view))
        self._view.setItemDelegateForColumn(COL_L2, LedDotDelegate(self._view))
        self._view.setItemDelegateForColumn(COL_L3, LedDotDelegate(self._view))
        self._view.setItemDelegateForColumn(COL_NAME, ColoredTextDelegate(self._view))
        self._view.setItemDelegateForColumn(COL_HB, ColoredTextDelegate(self._view))
        self._view.setItemDelegateForColumn(COL_ACTION, ColoredTextDelegate(self._view))
        header = self._view.horizontalHeader()
        header.resizeSection(COL_CHECK, 30)
        header.resizeSection(COL_L1, 34)
        header.resizeSection(COL_L2, 34)
        header.resizeSection(COL_L3, 34)
        header.resizeSection(COL_NAME, 220)
        header.resizeSection(COL_HB, 170)
        list_panel.layout().addWidget(self._view, 1)
        root.addWidget(list_panel, 1)

        log_panel = widgets.panel("Command Log — response / result for every command sent")
        self._log_text = QtWidgets.QPlainTextEdit()
        self._log_text.setReadOnly(True)
        self._log_text.setMaximumBlockCount(500)
        self._log_text.setFixedHeight(140)
        log_panel.layout().addWidget(self._log_text)
        root.addWidget(log_panel)

    # ── Device list refresh (background fetch, no main-thread network) ──
    def refresh_device_list(self):
        if self._refresh_inflight:
            return
        self._refresh_inflight = True
        self._btn_refresh.setEnabled(False)
        self._btn_refresh.setText("↻ Refreshing…")

        def _work():
            return command_center.telemetry_snapshot()

        def _done(telemetry):
            self._apply_device_list(telemetry or {})

        def _err(e):
            log.error(f"[GUI:CommandCentre] telemetry fetch failed: {e}", exc_info=True)
            self._apply_device_list({})

        run_bg(_work, on_done=_done, on_error=_err, scheduler=self.app.scheduler)

    def _row_for(self, device: str, data: dict) -> dict:
        stale = self._is_stale(data.get("last_ping_timestamp"))
        l1 = self._layer_color(data.get("layer1_initiator_active"), stale)
        l2 = self._layer_color(data.get("layer2_gui_running"), stale)
        l3 = self._layer_color(data.get("layer3_core_sync_running"), stale)
        self._true_color[device] = {"l1": l1, "l2": l2, "l3": l3}
        my_name = core.get_device_name()
        return {
            "l1_color": l1, "l2_color": l2, "l3_color": l3,
            "name_text": device + ("  (this device)" if device == my_name else ""),
            "name_color": theme.ACCENT if device == my_name else theme.FG,
            "hb_text": data.get("last_ping_timestamp", "—"),
            "hb_color": theme.RED if stale else theme.FG2,
            "action_text": "—", "action_color": theme.FG2,
        }

    def _apply_device_list(self, telemetry: dict):
        self._btn_refresh.setEnabled(True)
        self._btn_refresh.setText("↻ Refresh list")
        self._refresh_inflight = False

        self._telemetry_cache = dict(telemetry)
        devices = sorted(telemetry.keys())
        self._model.apply_snapshot(devices, lambda d: self._row_for(d, telemetry.get(d) or {}))

        total = len(devices)

        def _stale(d):
            return self._is_stale(self._telemetry_cache[d].get("last_ping_timestamp"))

        l1 = sum(1 for d in devices if self._telemetry_cache[d].get("layer1_initiator_active") and not _stale(d))
        l2 = sum(1 for d in devices if self._telemetry_cache[d].get("layer2_gui_running") and not _stale(d))
        l3 = sum(1 for d in devices if self._telemetry_cache[d].get("layer3_core_sync_running") and not _stale(d))
        self._lbl_l1.setText(f"Layer 1 · Initiator: {l1} / {total}")
        self._lbl_l2.setText(f"Layer 2 · GUI: {l2} / {total}")
        self._lbl_l3.setText(f"Layer 3 · Core Sync: {l3} / {total}")

        if self.app.is_tab_visible(self):
            self._detach_listeners()
            self._attach_listeners()

    def _is_stale(self, ts_str):
        if not ts_str:
            return True
        try:
            ts = datetime.datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
            return (datetime.datetime.now() - ts).total_seconds() > _CC_STALE_AFTER_SECONDS
        except Exception:
            return False

    def _layer_color(self, value, stale):
        if value is None:
            return theme.GREY_UNKNOWN
        if stale:
            return theme.RED
        return theme.GREEN if value else theme.RED

    # ── Ambient blink (pure repaint, zero Firebase, zero cost off-tab) ──
    def _blink_tick(self):
        self._blink_on = not self._blink_on
        if not self.app.is_tab_visible(self):
            return
        mix = 1.0 if self._blink_on else _CC_BLINK_DIM_MIX
        blended = {
            d: {k: _blend(c, mix) for k, c in colors.items()}
            for d, colors in self._true_color.items()
        }
        self._model.set_led_display_colors(blended)
        self._lbl_live.setStyleSheet(f"color:{_blend(theme.GREEN, mix)};")

    def _poll_freshness(self):
        if not self.app.is_tab_visible(self):
            return
        for device, data in list(self._telemetry_cache.items()):
            self._model.update_device_row(device, self._row_for(device, data))

    def on_shown(self):
        self._attach_listeners()

    def on_hidden(self):
        self._attach_generation += 1
        self._detach_listeners()

    def _on_device_view_clicked(self, index):
        if index.column() != COL_CHECK:
            return
        current = self._model.data(index, QtCore.Qt.CheckStateRole)
        new_state = QtCore.Qt.Unchecked if current == QtCore.Qt.Checked else QtCore.Qt.Checked
        self._model.setData(index, new_state, QtCore.Qt.CheckStateRole)

    # ── Live listeners (event-driven, per device) ───────────────
    #
    # BUGFIX (v23.1): db.reference(...).listen(...) opens a real network
    # (SSE) connection per call -- it is NOT free/instant. This used to
    # run in a tight loop directly on the GUI thread (inherited unchanged
    # from v22's _cc_attach_listeners), so with N devices, showing this
    # tab meant up to 3N+1 blocking network handshakes before the window
    # would repaint -- exactly the "laggy, especially in Command Centre"
    # symptom. Fixed the same way every other Firebase read in this app
    # already is: the actual .listen() calls happen on a background
    # thread; only the resulting handles + one log line get marshalled
    # back to the GUI thread. A generation counter guards against a race
    # where the tab is hidden again before the background attach
    # finishes -- in that case the just-opened connections are closed
    # immediately instead of being kept around for a tab that's no
    # longer visible.
    def _attach_listeners(self):
        if self._listener_handles:
            return  # already attached
        self._attach_generation += 1
        gen = self._attach_generation
        devices = list(self._telemetry_cache.keys())

        def _work():
            handles = []
            for device in devices:
                # OPTIMIZATION (v23.2): current_task (scl) and gui_control (icl)
                # are Firebase siblings under one parent, /System_Commands/{device}.
                # These two listeners existed purely for Command Centre's own
                # display (the functional listeners live in initiator.py and
                # icl_loader.py and are untouched) -- so they can be merged into
                # one listener per device on the shared parent, routed by
                # event.path.
                try:
                    h2 = db.reference(f"/System_Commands/{device}").listen(
                        lambda event, d=device: self.app.scheduler.after(0, self._on_command_event, d, event))
                    handles.append(h2)
                except Exception as e:
                    log.error(f"[GUI:CommandCentre] command status listen failed for {device}: {e}", exc_info=True)
            try:
                # OPTIMIZATION (v23.3): the old per-device h1
                # (/System_Telemetry/{device}) listener was duplicate work.
                # initiator.py's heartbeat always .set()s the *whole*
                # per-device node, so h_root -- listening one level up at
                # /System_Telemetry -- already receives that exact same
                # payload on every single heartbeat, with event.path telling
                # us which device it was for. h1 was just re-subscribing to
                # data h_root was already being handed for free. Dropped
                # entirely; _on_telemetry_root_event now both applies live
                # telemetry updates AND detects device add/remove, instead
                # of only doing the latter. Cuts the tab from 2N+1 to N+1.
                h_root = db.reference("/System_Telemetry").listen(
                    lambda event: self.app.scheduler.after(0, self._on_telemetry_root_event, event))
                handles.append(h_root)
            except Exception as e:
                log.error(f"[GUI:CommandCentre] telemetry root listen failed: {e}", exc_info=True)
            return handles

        def _done(handles):
            if gen != self._attach_generation:
                # Tab was hidden (and possibly reshown) again before this
                # background attach finished -- these connections are for
                # a request that's no longer current. Close them instead
                # of leaking sockets or double-attaching.
                for h in handles:
                    try:
                        h.close()
                    except Exception:
                        pass
                log.debug("[GUI:CommandCentre] discarded a stale listener attach (tab toggled during connect)")
                return
            self._listener_handles = handles
            log.info(f"[GUI:CommandCentre] attached {len(handles)} listeners "
                     f"(N+1 layout, background, non-blocking)")

        run_bg(_work, on_done=_done, scheduler=self.app.scheduler)

    def _detach_listeners(self):
        # BUGFIX (v23.2): h.close() tears down a real SSE connection and can
        # block for a non-trivial moment. This used to run synchronously on
        # the GUI thread (the teardown half of the same job _attach_listeners
        # already backgrounds in v23.1) -- so leaving Command Centre, or any
        # device-list refresh while it's visible, stalled the GUI once per
        # handle. Snapshot + clear immediately so the GUI thread never waits;
        # the actual .close() calls happen on a background thread.
        handles, self._listener_handles = self._listener_handles, []
        if not handles:
            return

        def _work():
            for h in handles:
                try:
                    h.close()
                except Exception:
                    pass

        run_bg(_work, scheduler=self.app.scheduler)

    def _on_telemetry_root_event(self, event):
        # Now the sole telemetry listener (see OPTIMIZATION note in
        # _attach_listeners) -- handles both live per-device updates
        # (what h1 used to do) and add/remove detection (what this already
        # did), since both arrive on this one connection.
        path = (event.path or "/").strip("/")
        segments = [s for s in path.split("/") if s]

        if not segments:
            # Initial snapshot on attach: event.data is the whole
            # /System_Telemetry node, {device: {...}, device2: {...}, ...}.
            data = event.data if isinstance(event.data, dict) else None
            if not data:
                return
            for device, device_data in data.items():
                if isinstance(device_data, dict):
                    self._apply_telemetry_data(device, device_data)
            return

        device = segments[0]

        if len(segments) > 1:
            return  # a single field changed under a device node; heartbeat
                     # always .set()s the whole node, so this isn't expected

        if event.data is None:
            log.info(f"[GUI:CommandCentre] device removed ({device}) — auto-refreshing list")
            self.refresh_device_list()
            return
        if device not in self._telemetry_cache:
            log.info(f"[GUI:CommandCentre] new device seen ({device}) — auto-refreshing list")
            self.refresh_device_list()
            return
        if isinstance(event.data, dict):
            self._apply_telemetry_data(device, event.data)

    def _apply_telemetry_data(self, device, data):
        self._telemetry_cache[device] = data
        self._model.update_device_row(device, self._row_for(device, data))

    def _on_command_event(self, device, event):
        # Single listener on /System_Commands/{device} standing in for the old
        # separate current_task (scl) + gui_control (icl) listeners -- tell
        # them apart via event.path, same as _on_telemetry_root_event already
        # does for the device-list root listener.
        path = (event.path or "/").strip("/")
        segments = [s for s in path.split("/") if s]

        if not segments:
            # Initial snapshot on attach: event.data is the whole node,
            # {"current_task": {...}, "gui_control": {...}}, not either
            # child directly -- unpack both.
            data = event.data if isinstance(event.data, dict) else None
            if not data:
                return
            if isinstance(data.get("current_task"), dict):
                self._apply_status_data(device, data["current_task"], "scl")
            if isinstance(data.get("gui_control"), dict):
                self._apply_status_data(device, data["gui_control"], "icl")
            return

        level = {"current_task": "scl", "gui_control": "icl"}.get(segments[0])
        if level is None:
            return  # some other child under /System_Commands/{device}; not ours
        data = event.data if isinstance(event.data, dict) else None
        if not data:
            return
        self._apply_status_data(device, data, level)

    def _apply_status_data(self, device, data, level="?"):
        status = data.get("status", "—")
        action = data.get("action", "—")
        msg = data.get("result_msg", "")
        color = {"pending": theme.YELLOW, "in_progress": theme.ACCENT,
                 "completed": theme.GREEN, "failed": theme.RED}.get(status, theme.FG2)
        self._model.update_device_row(device, {"action_text": status, "action_color": color})
        if status in ("completed", "failed", "in_progress"):
            self._log_append(device, action, status, msg, level)

    def _log_append(self, device, action, status, msg, level="?"):
        ts = datetime.datetime.now().strftime("%H:%M:%S")
        label = ACTIONS.get(action, {}).get("label", action)
        color = {"completed": theme.GREEN, "failed": theme.RED, "in_progress": theme.ACCENT}.get(status, theme.FG2)
        line = f"[{ts}] {device:<22} {level:<3} {label:<20} -> {status:<11} {msg}"
        self._log_text.appendHtml(f'<span style="color:{color}">{_html_escape(line)}</span>')

    def _send(self, action):
        selected = self._model.selected_devices()
        if not selected:
            QtWidgets.QMessageBox.information(self, "Command Centre", "Select at least one server first.")
            return
        meta = ACTIONS[action]
        needs_confirm = meta["destructive"] or len(selected) > 1
        if needs_confirm:
            names = ", ".join(selected) if len(selected) <= 5 else f"{len(selected)} servers"
            reply = QtWidgets.QMessageBox.question(
                self, "Confirm command", f"Send '{meta['label']}' to {names}?")
            if reply != QtWidgets.QMessageBox.Yes:
                return

        my_name = core.get_device_name()
        try:
            results = command_center.send_command(
                action=action, targets=selected, my_device_name=my_name, issued_by=my_name)
            failed = [d for d, ok in results.items() if not ok]
            if failed:
                QtWidgets.QMessageBox.warning(
                    self, "Command Centre",
                    f"'{meta['label']}' could not be sent to: {', '.join(failed)}\n"
                    f"(Firebase write failed — check connectivity / Debug Log)")
            self.app.dashboard.add_activity(f"Command '{meta['label']}' sent to {len(selected)} server(s)")
            for device, ok in results.items():
                self._log_append(device, action, "pending" if ok else "failed",
                                  "Command sent." if ok else "Firebase write failed.", level=meta["level"])
        except Exception as e:
            log.error(f"[GUI:CommandCentre] send_command failed: {e}", exc_info=True)
            QtWidgets.QMessageBox.critical(self, "Command Centre", f"Failed to send command:\n{e}")


def _html_escape(s: str) -> str:
    return (s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"))
