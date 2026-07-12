"""
gui/tabs/servers.py — Register a device, Firebase key, Google Drive OAuth,
and the live registered-servers table.
"""
import shutil
from pathlib import Path

from PySide6 import QtCore, QtWidgets

import core
import debug_logger as log

from .. import theme, widgets
from ..bridge import run_bg
from ..models import ListTableModel, servers_columns


class ServersTab(QtWidgets.QWidget):
    def __init__(self, app):
        super().__init__()
        self.app = app
        self._build()

    def _build(self):
        root = QtWidgets.QVBoxLayout(self)
        root.setContentsMargins(20, 16, 20, 12)
        root.setSpacing(10)

        # Register section
        reg_panel = widgets.panel("Register a Server Device")
        reg_row = QtWidgets.QHBoxLayout()
        reg_row.addWidget(widgets.dim_label("Device name:"))
        self._e_reg = QtWidgets.QLineEdit(core.get_device_name())
        reg_row.addWidget(self._e_reg)
        reg_row.addWidget(widgets.button("Register", self._do_register))
        reg_row.addStretch(1)
        reg_panel.layout().addLayout(reg_row)
        root.addWidget(reg_panel)

        # Firebase key section
        key_panel = widgets.panel("Firebase Service Account Key  (serviceAccountKey.json)")
        self._lbl_key_status = QtWidgets.QLabel()
        key_panel.layout().addWidget(self._lbl_key_status)
        key_row = QtWidgets.QHBoxLayout()
        self._e_key = QtWidgets.QLineEdit()
        key_row.addWidget(self._e_key, 1)
        key_row.addWidget(widgets.button("Browse…", self._browse_key, "ghost"))
        key_row.addWidget(widgets.button("Load & Connect", self._load_key, "purple"))
        key_panel.layout().addLayout(key_row)
        root.addWidget(key_panel)
        self._update_key_status()

        # Google Drive section
        gd_panel = widgets.panel("Google Drive OAuth  (client_secrets.json – Cloud RAM)")
        self._lbl_cs_status = QtWidgets.QLabel()
        self._lbl_tk_status = QtWidgets.QLabel()
        gd_panel.layout().addWidget(self._lbl_cs_status)
        gd_panel.layout().addWidget(self._lbl_tk_status)
        gd_row = QtWidgets.QHBoxLayout()
        gd_row.addWidget(widgets.button("🔑  Authorize Google Drive", self._do_gdrive_auth, "orange"))
        gd_row.addWidget(widgets.button("🗑  Revoke Token", self._do_gdrive_revoke, "ghost"))
        gd_row.addStretch(1)
        gd_panel.layout().addLayout(gd_row)
        root.addWidget(gd_panel)
        self._update_gdrive_status()

        # Server list
        list_panel = widgets.panel("Registered Servers  (live from Firebase)")
        self._model = ListTableModel(servers_columns(), key_fn=lambda r: r["name"])
        self._view = widgets.make_table_view(self._model)
        self._view.setItemDelegateForColumn(
            1, widgets.StatusTextDelegate(lambda t: theme.GREEN if "Online" in t else theme.RED)
        )
        list_panel.layout().addWidget(self._view, 1)
        list_panel.layout().addWidget(
            widgets.button("⟳ Refresh", self.refresh, "ghost"), 0, QtCore.Qt.AlignRight
        )
        root.addWidget(list_panel, 1)

        self.refresh()

    # ── Server list ───────────────────────────────────────────────
    def refresh(self):
        try:
            snap = core.get_status_snapshot()
            rows = [
                {"name": s, "status": "● Online" if s in snap["online"] else "○ Offline"}
                for s in snap["registered"]
            ]
            self._model.replace_rows(rows)
        except Exception as e:
            log.error(f"[GUI:ServerList] refresh: {e}", exc_info=True)

    # ── Actions ──────────────────────────────────────────────────
    def _do_register(self):
        name = self._e_reg.text().strip()
        if not name:
            QtWidgets.QMessageBox.warning(self, "Register", "Enter a device name.")
            return
        try:
            msg = core.register_server(name)
            QtWidgets.QMessageBox.information(self, "Register Server", msg)
            self.refresh()
            self.app.dashboard.refresh()
        except Exception as e:
            log.error(f"[GUI:Register] _do_register failed for '{name}': {e}", exc_info=True)
            QtWidgets.QMessageBox.critical(self, "Register Server", str(e))

    def _browse_key(self):
        p, _ = QtWidgets.QFileDialog.getOpenFileName(
            self, "Select serviceAccountKey.json", "", "JSON (*.json)")
        if p:
            self._e_key.setText(p)

    def _load_key(self):
        src_text = self._e_key.text().strip()
        if not src_text:
            return
        src = Path(src_text)
        if not src.is_file():
            QtWidgets.QMessageBox.critical(self, "Firebase Key", f"Not a file:\n{src}")
            return
        try:
            dest = core.APP_DIR / "serviceAccountKey.json"
            if src.resolve() != dest.resolve():
                shutil.copy2(str(src), str(dest))
            ok = core.init_firebase()
            if ok:
                QtWidgets.QMessageBox.information(self, "Firebase", "Connected successfully!")
            else:
                QtWidgets.QMessageBox.critical(
                    self, "Firebase", f"Connection failed.\n{core._firebase_error}\n\nSee Debug Log.")
            self._update_key_status()
            self.app.dashboard.refresh()
        except Exception as e:
            log.error(f"[GUI:LoadKey] _load_key failed: {e}", exc_info=True)
            QtWidgets.QMessageBox.critical(self, "Firebase Key", str(e))

    def _update_key_status(self):
        exists = core.FIREBASE_KEY.exists()
        self._lbl_key_status.setText(
            f"Current: {core.FIREBASE_KEY}  [{'✓ Found' if exists else '✗ Not found'}]")
        self._lbl_key_status.setStyleSheet(f"color:{theme.GREEN if exists else theme.RED}")

    def _update_gdrive_status(self):
        cs_ok = core.CLIENT_SECRETS.exists()
        self._lbl_cs_status.setText(f"Secrets: {core.CLIENT_SECRETS}  [{'✓ Found' if cs_ok else '✗ Not found'}]")
        self._lbl_cs_status.setStyleSheet(f"color:{theme.GREEN if cs_ok else theme.RED}")
        tk_ok = core.TOKEN_FILE.exists()
        self._lbl_tk_status.setText(
            f"Token: {core.TOKEN_FILE}  [{'✓ Authorized' if tk_ok else '○ Not yet authorized'}]")
        self._lbl_tk_status.setStyleSheet(f"color:{theme.GREEN if tk_ok else theme.YELLOW}")

    def _do_gdrive_auth(self):
        QtWidgets.QMessageBox.information(
            self, "Google Drive Auth",
            "A browser window will open for Google sign-in.\nPlease complete the login flow.")

        def _work():
            return core.get_drive_service()

        def _done(svc):
            if svc:
                QtWidgets.QMessageBox.information(self, "Google Drive", "OAuth successful! token.json saved.")
                self._update_gdrive_status()
            else:
                QtWidgets.QMessageBox.critical(self, "Google Drive", "OAuth failed. Check Debug Log.")

        def _err(e):
            log.error(f"[GUI:GDriveAuth] OAuth flow raised: {e}", exc_info=True)
            QtWidgets.QMessageBox.critical(self, "Google Drive", str(e))

        run_bg(_work, on_done=_done, on_error=_err, scheduler=self.app.scheduler)

    def _do_gdrive_revoke(self):
        if core.TOKEN_FILE.exists():
            core.TOKEN_FILE.unlink()
            QtWidgets.QMessageBox.information(self, "Revoke", "token.json deleted. Drive access revoked.")
            self._update_gdrive_status()
        else:
            QtWidgets.QMessageBox.information(self, "Revoke", "No token.json found.")
