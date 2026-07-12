"""
gui/tabs/dashboard.py — System Overview + Live Sync Activity feed.
Pure label/text updates, same as v22 — this tab was never the freeze
source, so it's a direct, low-risk port.
"""
import datetime

from PySide6 import QtCore, QtWidgets

import core
import debug_logger as log

from .. import theme, widgets


class DashboardTab(QtWidgets.QWidget):
    def __init__(self, app):
        super().__init__()
        self.app = app
        self._build()

    def _build(self):
        root = QtWidgets.QVBoxLayout(self)
        root.setContentsMargins(20, 16, 20, 12)
        root.addWidget(widgets.heading("System Overview"))

        row = QtWidgets.QHBoxLayout()
        row.setSpacing(12)
        root.addLayout(row, 1)

        # Left panel — stats
        stats_panel = widgets.panel()
        stats_layout = QtWidgets.QFormLayout()
        stats_layout.setSpacing(8)
        stats_panel.layout().addLayout(stats_layout)
        self._labels = {}
        for label, key in [
            ("Firebase", "firebase"), ("Registered", "registered"),
            ("Online", "online"), ("Offline", "offline"),
            ("Projects", "projects"), ("App Dir", "app_dir"),
            ("Server Dir", "server_dir"), ("Key File", "key_present"),
        ]:
            lbl = QtWidgets.QLabel("—")
            lbl.setWordWrap(True)
            stats_layout.addRow(widgets.dim_label(f"{label}:"), lbl)
            self._labels[key] = lbl
        row.addWidget(stats_panel, 1)

        # Right panel — live activity
        activity_panel = widgets.panel("Live Sync Activity")
        self._activity = QtWidgets.QPlainTextEdit()
        self._activity.setReadOnly(True)
        self._activity.setMaximumBlockCount(500)  # built-in ring buffer, no manual trimming needed
        self._activity.setStyleSheet(f"background:#0a0e14; color:{theme.TEAL};")
        activity_panel.layout().addWidget(self._activity)
        row.addWidget(activity_panel, 1)

        root.addWidget(widgets.button("⟳  Refresh Dashboard", self.refresh), 0,
                        alignment=QtCore.Qt.AlignHCenter)

        self.refresh()

    def add_activity(self, msg: str):
        ts = datetime.datetime.now().strftime("%H:%M:%S")
        self._activity.appendPlainText(f"[{ts}]  {msg}")

    def refresh(self):
        try:
            snap = core.get_status_snapshot()
            L = self._labels
            L["firebase"].setText(snap["firebase"])
            L["registered"].setText(f"{len(snap['registered'])}  →  " + (", ".join(snap["registered"]) or "—"))
            L["online"].setText(f"{len(snap['online'])}  →  " + (", ".join(snap["online"]) or "—"))
            L["offline"].setText(f"{len(snap['offline'])}  →  " + (", ".join(snap["offline"]) or "—"))
            L["projects"].setText(str(len(snap["projects"])))
            L["app_dir"].setText(snap["app_dir"][-60:])
            L["server_dir"].setText(snap["server_dir"][-60:])
            key_ok = snap["key_present"]
            L["key_present"].setText("✓ Found" if key_ok else "✗ Not found")
            L["key_present"].setStyleSheet(f"color:{theme.GREEN if key_ok else theme.RED}")
            self.app.set_status_firebase(snap["firebase"][:30])
            self.app.set_status_dir(snap["server_dir"][-40:])
            n_proj = len(snap["projects"])
            self.app.set_status_sync(f"{n_proj} project(s) mirrored", n_proj > 0)
        except Exception as e:
            log.error(f"[GUI:Dashboard] refresh: {e}", exc_info=True)
