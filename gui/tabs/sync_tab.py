"""
gui/tabs/sync_tab.py — Active Transfers, Inventory Index, Journal Index.

This tab held the worst freeze in v22: _refresh_transfer_list() did a full
tree.delete()+tree.insert() loop over every in-flight transfer, on the Tk
main thread, every time the (throttled, but still frequent) Firebase
stream callback fired. With sync running at ~11,000 files/hr that list
can have thousands of live rows.

Fix here has two parts:
  1. QTableView never creates a widget per row — only visible rows are
     ever painted, so render cost stops scaling with row count.
  2. ListTableModel.replace_rows() diffs by key instead of clearing and
     rebuilding, so a same-rows-different-values refresh (the overwhelming
     majority of ticks) is just cell repaints, not a full teardown.
Nothing here reads PROJECT_SYNC_STATE any differently than v22 did (same
lock, same shallow-copy discipline) — only how the widget layer consumes
that data has changed.
"""
from PySide6 import QtCore, QtWidgets

import core
import debug_logger as log

from .. import theme, widgets
from ..bridge import run_bg
from ..models import ListTableModel, transfer_columns, inventory_columns, journal_columns


class SyncTab(QtWidgets.QWidget):
    def __init__(self, app):
        super().__init__()
        self.app = app
        self._build()

    def _build(self):
        root = QtWidgets.QVBoxLayout(self)
        root.setContentsMargins(20, 16, 20, 12)
        root.setSpacing(10)
        root.addWidget(widgets.heading("Project Sync Status  (3-Index Distributed Mirror)"))

        top_row = QtWidgets.QHBoxLayout()
        root.addLayout(top_row, 1)

        # Active transfers
        xfer_panel = widgets.panel("Active Transfers  (Google Drive Cloud RAM)")
        self._xfer_model = ListTableModel(transfer_columns(), key_fn=lambda r: (r["project"], r["uuid"]))
        self._xfer_view = widgets.make_table_view(self._xfer_model)
        self._xfer_view.setItemDelegateForColumn(
            3, widgets.StatusTextDelegate(self._transfer_status_color))
        xfer_panel.layout().addWidget(self._xfer_view, 1)
        top_row.addWidget(xfer_panel, 1)

        # Inventory
        inv_panel = widgets.panel("Inventory Index  (Flat UUID Map)")
        sel_row = QtWidgets.QHBoxLayout()
        sel_row.addWidget(widgets.dim_label("Project:"))
        self._cb_inv_proj = QtWidgets.QComboBox()
        sel_row.addWidget(self._cb_inv_proj, 1)
        sel_row.addWidget(widgets.button("Load", self._load_inventory, "purple"))
        inv_panel.layout().addLayout(sel_row)
        self._inv_model = ListTableModel(inventory_columns(), key_fn=lambda r: r["uuid"])
        self._inv_view = widgets.make_table_view(self._inv_model)
        inv_panel.layout().addWidget(self._inv_view, 1)
        top_row.addWidget(inv_panel, 1)

        # Journal
        jrn_panel = widgets.panel("Journal Index  (Change History)")
        jrn_sel = QtWidgets.QHBoxLayout()
        self._cb_jrn_proj = QtWidgets.QComboBox()
        jrn_sel.addWidget(self._cb_jrn_proj, 1)
        jrn_sel.addWidget(widgets.button("Load Journal", self._load_journal, "teal"))
        jrn_sel.addWidget(widgets.button("⟳ Refresh All", self.refresh, "ghost"))
        jrn_panel.layout().addLayout(jrn_sel)
        self._jrn_model = ListTableModel(journal_columns(), key_fn=lambda r: r["gsid"])
        self._jrn_view = widgets.make_table_view(self._jrn_model)
        jrn_panel.layout().addWidget(self._jrn_view, 1)
        root.addWidget(jrn_panel, 1)

        self.refresh()

    @staticmethod
    def _transfer_status_color(text):
        return {
            "READY": theme.GREEN, "COMPLETE": theme.GREEN,
            "FAILED": theme.RED, "ERROR": theme.RED,
            "PENDING": theme.YELLOW, "IN_PROGRESS": theme.ACCENT,
        }.get(str(text).upper(), theme.FG)

    def refresh(self):
        try:
            proj_names = [r[1] for r in core.read_projects() if len(r) > 1]
            for cb in (self._cb_inv_proj, self._cb_jrn_proj):
                current = cb.currentText()
                cb.blockSignals(True)
                cb.clear()
                cb.addItems(proj_names)
                if current in proj_names:
                    cb.setCurrentText(current)
                elif proj_names:
                    cb.setCurrentIndex(0)
                cb.blockSignals(False)
        except Exception as e:
            log.error(f"[GUI:SyncTab] refresh (project list): {e}", exc_info=True)
        self.refresh_transfers()

    def refresh_transfers(self):
        """The hot path — called on (throttled) every Firebase tick while
        this tab is visible. Same lock discipline as v22: acquire
        PROJECT_SYNC_LOCK only long enough to grab shallow copies, then do
        all the formatting work outside the lock."""
        try:
            with core.PROJECT_SYNC_LOCK:
                proj_names = list(core.PROJECT_SYNC_STATE.keys())

            rows = []
            for proj_name in proj_names:
                with core.PROJECT_SYNC_LOCK:
                    transfer_data = core.PROJECT_SYNC_STATE.get(proj_name, {}).get("transfer", {}).copy()
                if not isinstance(transfer_data, dict):
                    continue
                for file_uuid, entry in transfer_data.items():
                    if not isinstance(entry, dict):
                        continue
                    status = entry.get("status", "?")
                    fname = entry.get("file_name", "?")
                    total = entry.get("total_chunks", 1)
                    chunks_raw = entry.get("chunks", {})
                    chunks_iterable = chunks_raw.values() if isinstance(chunks_raw, dict) else chunks_raw
                    done_c = len([c for c in chunks_iterable if isinstance(c, dict) and c.get("status") == "READY"])
                    rows.append({
                        "project": proj_name,
                        "uuid": file_uuid[:12],
                        "name": fname,
                        "status": status,
                        "progress": f"{done_c}/{total}",
                    })
            self._xfer_model.replace_rows(rows)
        except Exception as e:
            log.error(f"[GUI:TransferList] refresh_transfers: {e}", exc_info=True)

    def _load_inventory(self):
        proj = self._cb_inv_proj.currentText().strip()
        if not proj:
            QtWidgets.QMessageBox.information(self, "Inventory", "Select a project.")
            return
        try:
            inv = core.get_local_inventory(proj)
            rows = []
            for uid, meta in inv.get("files", {}).items():
                rows.append({
                    "uuid": uid[:12], "type": "FILE", "name": meta.get("name", "?"),
                    "parent": (meta.get("parent_id", "?") or "root")[:12],
                    "size": meta.get("size_bytes", 0), "hash": (meta.get("checksum", "?") or "")[:8],
                })
            for uid, meta in inv.get("folders", {}).items():
                rows.append({
                    "uuid": uid[:12], "type": "FOLDER", "name": meta.get("name", "?"),
                    "parent": (meta.get("parent_id", "?") or "root")[:12],
                    "size": "—", "hash": "—",
                })
            self._inv_model.replace_rows(rows)
        except Exception as e:
            log.error(f"[GUI:Inventory] _load_inventory failed for '{proj}': {e}", exc_info=True)
            QtWidgets.QMessageBox.critical(self, "Inventory", str(e))

    def _load_journal(self):
        proj = self._cb_jrn_proj.currentText().strip()
        if not proj:
            QtWidgets.QMessageBox.information(self, "Journal", "Select a project.")
            return

        def _work():
            return core._fb_get(core.journal_path(proj))

        def _done(data):
            self._populate_journal(data)

        def _err(e):
            log.error(f"[GUI:Journal] fetch failed for '{proj}': {e}", exc_info=True)
            QtWidgets.QMessageBox.critical(self, "Journal", str(e))

        run_bg(_work, on_done=_done, on_error=_err, scheduler=self.app.scheduler)

    def _populate_journal(self, data):
        import datetime
        try:
            if not isinstance(data, dict):
                self._jrn_model.replace_rows([])
                return
            rows = []
            for gsid, entry in sorted(data.items(), reverse=True):
                if not isinstance(entry, dict):
                    continue
                ts = entry.get("timestamp", 0)
                ts_str = (datetime.datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")
                          if ts else "?")
                rows.append({
                    "gsid": gsid[:24], "action": entry.get("action", "?"),
                    "uuid": (entry.get("uuid", "?") or "")[:12],
                    "origin": entry.get("origin", "?"), "timestamp": ts_str,
                })
            self._jrn_model.replace_rows(rows)
        except Exception as e:
            log.error(f"[GUI:Journal] _populate_journal: {e}", exc_info=True)
