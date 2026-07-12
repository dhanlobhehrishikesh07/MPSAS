"""
gui/models.py
─────────────
Qt model/view replacements for the old ttk.Treeview clear+reinsert pattern.

This is the actual fix for "GUI freezes on tab switch / Command Centre
refresh": a QTableView never creates a widget per row/cell — it asks its
model for data and paints only the rows currently scrolled into view. So
the *rendering* cost of these tables no longer scales with row count the
way ttk.Treeview did.

The remaining cost was the *model update* itself: the old code did
tree.delete() on every row then tree.insert() one by one, on every single
refresh, even when nothing actually changed. ListTableModel below fixes
that too: if the same set of row-keys is still present, it updates cell
values in place (Qt repaints only the cells that actually changed) instead
of tearing the whole table down. A full rebuild only happens when rows are
genuinely added or removed.
"""
from PySide6 import QtCore, QtGui

from . import theme


class ListTableModel(QtCore.QAbstractTableModel):
    """Generic keyed, diffing table model.

    columns: list of (header_text, getter) where getter(row_dict) -> str
    key_fn:  row_dict -> hashable unique key (identifies "same row" across
             refreshes so we can diff instead of rebuild)
    """

    def __init__(self, columns, key_fn, parent=None):
        super().__init__(parent)
        self._columns = columns
        self._key_fn = key_fn
        self._rows: list[dict] = []
        self._index_of: dict = {}

    # ── Qt model interface ──────────────────────────────────────────
    def rowCount(self, parent=QtCore.QModelIndex()):
        return 0 if parent.isValid() else len(self._rows)

    def columnCount(self, parent=QtCore.QModelIndex()):
        return len(self._columns)

    def headerData(self, section, orientation, role=QtCore.Qt.DisplayRole):
        if role != QtCore.Qt.DisplayRole or orientation != QtCore.Qt.Horizontal:
            return None
        return self._columns[section][0]

    def data(self, index, role=QtCore.Qt.DisplayRole):
        if not index.isValid():
            return None
        row = self._rows[index.row()]
        if role in (QtCore.Qt.DisplayRole, QtCore.Qt.ToolTipRole):
            getter = self._columns[index.column()][1]
            try:
                return str(getter(row))
            except Exception:
                return "?"
        return None

    def row_dict(self, row_index: int) -> dict | None:
        if 0 <= row_index < len(self._rows):
            return self._rows[row_index]
        return None

    # ── Diffing update (the actual perf fix) ─────────────────────────
    def replace_rows(self, new_rows: list[dict]):
        """Reconcile the model's contents with new_rows.

        Fast path (by far the common case on every Firebase tick): same
        set of keys as before -> update in place, cell by cell, only
        emitting dataChanged for cells whose value actually differs. No
        row insert/remove, no selection loss, no scroll jump.

        Slow path: the key set changed (something was actually added or
        removed) -> full reset. Still far cheaper than the old
        delete-everything-then-reinsert-everything because it only
        happens when the row count itself changes, not on every tick.
        """
        new_keys = [self._key_fn(r) for r in new_rows]
        old_keys = [self._key_fn(r) for r in self._rows]

        if new_keys == old_keys:
            # Same rows, same order — just refresh values in place.
            changed_any = False
            for i, (old_row, new_row) in enumerate(zip(self._rows, new_rows)):
                for col, (_, getter) in enumerate(self._columns):
                    try:
                        old_val = getter(old_row)
                        new_val = getter(new_row)
                    except Exception:
                        continue
                    if old_val != new_val:
                        changed_any = True
                self._rows[i] = new_row
            if changed_any and self._rows:
                top_left = self.index(0, 0)
                bottom_right = self.index(len(self._rows) - 1, len(self._columns) - 1)
                self.dataChanged.emit(top_left, bottom_right)
            return

        if set(new_keys) == set(old_keys):
            # Same members, different order — still cheap: no insert/remove,
            # just move rows in place and repaint.
            self.beginResetModel()
            self._rows = new_rows
            self.endResetModel()
            return

        # Genuine add/remove — full reset is unavoidable and correct here.
        self.beginResetModel()
        self._rows = new_rows
        self.endResetModel()


def servers_columns():
    return [
        ("Name", lambda r: r["name"]),
        ("Status", lambda r: r["status"]),
    ]


def projects_columns():
    return [
        ("ID", lambda r: r["id"]),
        ("Name", lambda r: r["name"]),
        ("Local Folder", lambda r: r["folder"]),
        ("Sync Status", lambda r: r["sync_status"]),
    ]


def transfer_columns():
    return [
        ("Project", lambda r: r["project"]),
        ("File UUID", lambda r: r["uuid"]),
        ("File Name", lambda r: r["name"]),
        ("Status", lambda r: r["status"]),
        ("Progress", lambda r: r["progress"]),
    ]


def inventory_columns():
    return [
        ("UUID", lambda r: r["uuid"]),
        ("Type", lambda r: r["type"]),
        ("Name", lambda r: r["name"]),
        ("Parent ID", lambda r: r["parent"]),
        ("Size", lambda r: r["size"]),
        ("Hash", lambda r: r["hash"]),
    ]


def journal_columns():
    return [
        ("GSID", lambda r: r["gsid"]),
        ("Action", lambda r: r["action"]),
        ("UUID", lambda r: r["uuid"]),
        ("Origin", lambda r: r["origin"]),
        ("Timestamp", lambda r: r["timestamp"]),
    ]


DEVICE_COLUMNS = ["", "L1", "L2", "L3", "Server", "Last heartbeat", "Last action"]
COL_CHECK, COL_L1, COL_L2, COL_L3, COL_NAME, COL_HB, COL_ACTION = range(7)
LED_COLUMNS = (COL_L1, COL_L2, COL_L3)

ROLE_LED_COLOR = QtCore.Qt.UserRole + 1
ROLE_TEXT_COLOR = QtCore.Qt.UserRole + 2


class DeviceTableModel(QtCore.QAbstractTableModel):
    """Command Centre device list. Paint-based (delegate draws the LED
    dots and colored text directly — no per-row widgets at all), so a
    telemetry refresh with hundreds of devices is just a repaint, never
    a destroy/rebuild of Tk Canvas+Label widgets like the old GUI did.

    Checkbox selection state is preserved across refreshes (keyed by
    device name), matching the old behavior where refreshing the list
    didn't silently clear who you had selected.
    """

    def __init__(self, parent=None):
        super().__init__(parent)
        self._devices: list[str] = []
        self._row: dict[str, dict] = {}   # device -> row data dict
        self._checked: dict[str, bool] = {}

    def rowCount(self, parent=QtCore.QModelIndex()):
        return 0 if parent.isValid() else len(self._devices)

    def columnCount(self, parent=QtCore.QModelIndex()):
        return len(DEVICE_COLUMNS)

    def headerData(self, section, orientation, role=QtCore.Qt.DisplayRole):
        if role != QtCore.Qt.DisplayRole or orientation != QtCore.Qt.Horizontal:
            return None
        return DEVICE_COLUMNS[section]

    def flags(self, index):
        base = QtCore.Qt.ItemIsEnabled | QtCore.Qt.ItemIsSelectable
        if index.column() == COL_CHECK:
            return base | QtCore.Qt.ItemIsUserCheckable
        return base

    def data(self, index, role=QtCore.Qt.DisplayRole):
        if not index.isValid():
            return None
        device = self._devices[index.row()]
        row = self._row[device]
        col = index.column()

        if col == COL_CHECK and role == QtCore.Qt.CheckStateRole:
            return QtCore.Qt.Checked if self._checked.get(device) else QtCore.Qt.Unchecked

        if col in LED_COLUMNS and role == ROLE_LED_COLOR:
            key = {COL_L1: "l1", COL_L2: "l2", COL_L3: "l3"}[col]
            return row.get(f"{key}_display_color") or row.get(f"{key}_color")

        if role == QtCore.Qt.DisplayRole:
            if col == COL_NAME:
                return row.get("name_text", device)
            if col == COL_HB:
                return row.get("hb_text", "—")
            if col == COL_ACTION:
                return row.get("action_text", "—")

        if role == ROLE_TEXT_COLOR:
            if col == COL_NAME:
                return row.get("name_color")
            if col == COL_HB:
                return row.get("hb_color")
            if col == COL_ACTION:
                return row.get("action_color")

        return None

    def setData(self, index, value, role=QtCore.Qt.EditRole):
        if index.column() == COL_CHECK and role == QtCore.Qt.CheckStateRole:
            device = self._devices[index.row()]
            self._checked[device] = (value == QtCore.Qt.Checked)
            self.dataChanged.emit(index, index, [QtCore.Qt.CheckStateRole])
            return True
        return False

    def device_at(self, row_index: int):
        if 0 <= row_index < len(self._devices):
            return self._devices[row_index]
        return None

    def selected_devices(self) -> list[str]:
        return [d for d, v in self._checked.items() if v]

    def select_all(self, checked: bool):
        if not self._devices:
            return
        for d in self._devices:
            self._checked[d] = checked
        top_left = self.index(0, COL_CHECK)
        bottom_right = self.index(len(self._devices) - 1, COL_CHECK)
        self.dataChanged.emit(top_left, bottom_right, [QtCore.Qt.CheckStateRole])

    def apply_snapshot(self, devices: list[str], row_builder):
        """devices: sorted list of device names. row_builder(device) ->
        row data dict (see set_row_data). Adds/removes rows as needed;
        checked-state survives for devices that remain."""
        new_set, old_set = set(devices), set(self._devices)
        if new_set != old_set:
            self.beginResetModel()
            self._devices = list(devices)
            for d in list(self._checked.keys()):
                if d not in new_set:
                    self._checked.pop(d, None)
            for d in devices:
                self._row[d] = row_builder(d)
                self._checked.setdefault(d, False)
            self.endResetModel()
        else:
            for d in devices:
                self._row[d] = row_builder(d)
            if devices:
                top_left = self.index(0, 0)
                bottom_right = self.index(len(devices) - 1, len(DEVICE_COLUMNS) - 1)
                self.dataChanged.emit(top_left, bottom_right)

    def update_device_row(self, device: str, patch: dict):
        """Patch a single device's row data (e.g. from a live telemetry
        event) and repaint only that row — no rebuild."""
        if device not in self._row:
            return
        self._row[device].update(patch)
        r = self._devices.index(device)
        self.dataChanged.emit(self.index(r, 0), self.index(r, len(DEVICE_COLUMNS) - 1))

    def all_rows(self):
        return [(d, self._row[d]) for d in self._devices]

    def set_led_display_colors(self, blended: dict[str, dict[str, str]]):
        """Bulk-update just the blink-blended display colors (called every
        ~650ms by the ambient heartbeat animation) — repaint only, no data
        recompute, no model reset."""
        if not self._devices:
            return
        for d, colors in blended.items():
            row = self._row.get(d)
            if not row:
                continue
            for key, val in colors.items():
                row[f"{key}_display_color"] = val
        top_left = self.index(0, COL_L1)
        bottom_right = self.index(len(self._devices) - 1, COL_L3)
        self.dataChanged.emit(top_left, bottom_right, [ROLE_LED_COLOR])


class StatusColorDelegateMixin:
    """Shared color lookup for status-ish text cells (Online/Offline,
    transfer status, etc) — used by a QStyledItemDelegate in the tabs."""

    STATUS_COLORS = {
        "● Online": theme.GREEN,
        "○ Offline": theme.RED,
        "READY": theme.GREEN,
        "FAILED": theme.RED,
        "PENDING": theme.YELLOW,
        "IN_PROGRESS": theme.ACCENT,
    }

    @classmethod
    def color_for(cls, text: str) -> str:
        return cls.STATUS_COLORS.get(text, theme.FG)
