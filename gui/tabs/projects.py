"""
gui/tabs/projects.py — Create project, live projects table (from Firebase),
open folder, force replay journal.
"""
import os
import subprocess
import sys
from pathlib import Path

from PySide6 import QtCore, QtWidgets

import core
import debug_logger as log

from .. import widgets
from ..bridge import run_bg
from ..models import ListTableModel, projects_columns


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


class ProjectsTab(QtWidgets.QWidget):
    def __init__(self, app):
        super().__init__()
        self.app = app
        self._build()

    def _build(self):
        root = QtWidgets.QVBoxLayout(self)
        root.setContentsMargins(20, 16, 20, 12)
        root.setSpacing(10)

        create_panel = widgets.panel("Create New Project")
        create_panel.layout().addWidget(
            widgets.dim_label("All registered servers will automatically mirror this project folder."))
        row = QtWidgets.QHBoxLayout()
        row.addWidget(widgets.dim_label("Project Name:"))
        self._e_pname = QtWidgets.QLineEdit()
        self._e_pname.setFixedWidth(280)
        row.addWidget(self._e_pname)
        row.addWidget(widgets.button("✦  Create Project", self._do_create, "teal"))
        row.addStretch(1)
        create_panel.layout().addLayout(row)
        root.addWidget(create_panel)

        list_panel = widgets.panel("All Projects  (live from Firebase)")
        self._model = ListTableModel(projects_columns(), key_fn=lambda r: r["id"])
        self._view = widgets.make_table_view(self._model)
        list_panel.layout().addWidget(self._view, 1)
        btn_row = QtWidgets.QHBoxLayout()
        btn_row.addWidget(widgets.button("⟳ Refresh", self.refresh, "ghost"))
        btn_row.addWidget(widgets.button("📂 Open Folder", self._open_folder, "ghost"))
        btn_row.addWidget(widgets.button("🔄 Force Replay Journal", self._do_replay, "orange"))
        btn_row.addStretch(1)
        list_panel.layout().addLayout(btn_row)
        root.addWidget(list_panel, 1)

        self.refresh()

    def refresh(self):
        try:
            rows = []
            for r in core.read_projects():
                if len(r) < 2:
                    continue
                proj_id, proj_name = r[0], r[1].strip()
                folder = str(core.SERVER_DIR / proj_name)
                sync_st = "✓ Folder exists" if Path(folder).exists() else "⚠ Creating…"
                rows.append({"id": str(proj_id), "name": proj_name, "folder": folder, "sync_status": sync_st})
            self._model.replace_rows(rows)
        except Exception as e:
            log.error(f"[GUI:ProjectList] refresh: {e}", exc_info=True)

    def _selected_row(self):
        idxs = self._view.selectionModel().selectedRows()
        if not idxs:
            return None
        return self._model.row_dict(idxs[0].row())

    def _do_create(self):
        name = self._e_pname.text().strip()
        if not name:
            QtWidgets.QMessageBox.warning(self, "Create Project", "Enter a project name.")
            return
        try:
            msg = core.register_project(name)
            QtWidgets.QMessageBox.information(self, "Create Project", msg)
            self.app.dashboard.add_activity(f"Project created: {name}")
            self.refresh()
            self.app.dashboard.refresh()
        except Exception as e:
            log.error(f"[GUI:CreateProject] failed for '{name}': {e}", exc_info=True)
            QtWidgets.QMessageBox.critical(self, "Create Project", str(e))

    def _open_folder(self):
        row = self._selected_row()
        if not row:
            QtWidgets.QMessageBox.information(self, "Open Folder", "Select a project first.")
            return
        folder = Path(row["folder"])
        if folder.exists():
            _explorer(folder)
        else:
            QtWidgets.QMessageBox.warning(self, "Open Folder", f"Folder not found:\n{folder}")

    def _do_replay(self):
        row = self._selected_row()
        if not row:
            QtWidgets.QMessageBox.information(self, "Replay", "Select a project first.")
            return
        proj_name = row["name"]

        def _work():
            core.replay_journal(proj_name)
            return proj_name

        def _done(name):
            QtWidgets.QMessageBox.information(self, "Replay", f"Journal replay complete for: {name}")
            self.app.sync_tab.refresh()

        def _err(e):
            log.error(f"[GUI:ForceReplay] replay failed for '{proj_name}': {e}", exc_info=True)
            QtWidgets.QMessageBox.critical(self, "Replay", f"Replay failed for {proj_name}:\n{e}")

        run_bg(_work, on_done=_done, on_error=_err, scheduler=self.app.scheduler)
        QtWidgets.QMessageBox.information(self, "Replay", f"Journal replay started for: {proj_name}\nSee Debug Log.")
