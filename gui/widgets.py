"""
gui/widgets.py
───────────────
Small reusable widget factories + QStyledItemDelegate subclasses.

The delegates are the other half of the performance fix described in
models.py: they let a QTableView draw colored status text or LED dots
directly during paint, with zero per-cell widgets. Only visible rows are
ever painted, so cost no longer scales with total row count the way the
old Tk Treeview (which was still just text-only) combined with hand-built
Canvas+Label rows (Command Centre) did.
"""
from PySide6 import QtCore, QtGui, QtWidgets

from . import theme
from .models import ROLE_LED_COLOR, ROLE_TEXT_COLOR, COL_CHECK


def panel(title: str = None) -> QtWidgets.QFrame:
    f = QtWidgets.QFrame()
    f.setProperty("role", "panel")
    layout = QtWidgets.QVBoxLayout(f)
    layout.setContentsMargins(14, 12, 14, 14)
    layout.setSpacing(8)
    if title:
        lbl = QtWidgets.QLabel(title)
        lbl.setProperty("role", "heading")
        layout.addWidget(lbl)
    return f


def heading(text: str) -> QtWidgets.QLabel:
    lbl = QtWidgets.QLabel(text)
    lbl.setProperty("role", "heading")
    return lbl


def dim_label(text: str) -> QtWidgets.QLabel:
    lbl = QtWidgets.QLabel(text)
    lbl.setProperty("role", "dim")
    return lbl


def button(text: str, on_click, variant: str = None) -> QtWidgets.QPushButton:
    b = QtWidgets.QPushButton(text)
    if variant:
        b.setProperty("variant", variant)
    b.setCursor(QtCore.Qt.PointingHandCursor)
    if on_click:
        # BUGFIX: QPushButton.clicked is clicked(bool checked=False) — Qt always
        # passes that bool positionally to whatever's connected. Every call site
        # in this app passes a zero-argument callable (a bound method, or a
        # lambda that already captures what it needs via its own default args,
        # e.g. `lambda a=action: self._send(a)`). Connecting on_click directly
        # let Qt's `checked` argument silently clobber that lambda's own default
        # (`a` became `False` instead of `action`) -- e.g. Command Centre's
        # layer buttons all failed with KeyError: False. Wrapping here so Qt's
        # bool is swallowed and on_click is always invoked with zero arguments,
        # exactly as every caller in this codebase already assumes.
        b.clicked.connect(lambda _checked=False, fn=on_click: fn())
    return b


def make_table_view(model) -> QtWidgets.QTableView:
    """Standard fast table: no per-item widgets, alternating rows,
    stretch-last-column, sensible row height."""
    view = QtWidgets.QTableView()
    view.setModel(model)
    view.setAlternatingRowColors(True)
    view.setSelectionBehavior(QtWidgets.QAbstractItemView.SelectRows)
    view.setEditTriggers(QtWidgets.QAbstractItemView.NoEditTriggers)
    view.verticalHeader().setVisible(False)
    view.verticalHeader().setDefaultSectionSize(24)
    view.horizontalHeader().setStretchLastSection(True)
    view.setSortingEnabled(False)
    # BUGFIX (v23.4): this used to be
    #   view.setUniformRowHeights = getattr(view, "setUniformRowHeights", None)
    # which is a no-op -- it assigns an instance attribute, it never calls
    # anything, and setUniformRowHeights isn't even a QTableView method (it's
    # QTreeView/QListView-only), so getattr always returned None and nothing
    # was ever enabled. QTableView doesn't have (or need) that call; the real
    # equivalent optimization is a fixed vertical header section size, which
    # is already set two lines above via setDefaultSectionSize(24) — that's
    # what actually keeps row-height layout O(1) instead of per-row. Dropped
    # the dead line entirely rather than leave misleading no-op code in place.
    return view


class LedDotDelegate(QtWidgets.QStyledItemDelegate):
    """Paints a small filled circle using the color stored under
    ROLE_LED_COLOR — the direct replacement for the old per-row
    tk.Canvas ovals in Command Centre. Nothing is instantiated per row;
    this same delegate instance paints every LED cell in the column."""

    def paint(self, painter: QtGui.QPainter, option, index):
        color = index.data(ROLE_LED_COLOR) or theme.BORDER
        painter.save()
        if option.state & QtWidgets.QStyle.State_Selected:
            painter.fillRect(option.rect, QtGui.QColor(theme.SEL))
        painter.setRenderHint(QtGui.QPainter.Antialiasing, True)
        painter.setBrush(QtGui.QColor(color))
        painter.setPen(QtCore.Qt.NoPen)
        d = min(option.rect.width(), option.rect.height()) - 10
        d = max(d, 6)
        cx = option.rect.center().x()
        cy = option.rect.center().y()
        painter.drawEllipse(QtCore.QPointF(cx, cy), d / 2, d / 2)
        painter.restore()

    def sizeHint(self, option, index):
        return QtCore.QSize(30, 22)


class ColoredTextDelegate(QtWidgets.QStyledItemDelegate):
    """Draws DisplayRole text using the color stored under ROLE_TEXT_COLOR
    if present, else the default palette text color. Used for the Command
    Centre Server/Heartbeat/Action columns (stale heartbeat -> red, etc)
    without needing a QLabel per cell."""

    def paint(self, painter: QtGui.QPainter, option, index):
        painter.save()
        if option.state & QtWidgets.QStyle.State_Selected:
            painter.fillRect(option.rect, QtGui.QColor(theme.SEL))
        color = index.data(ROLE_TEXT_COLOR) or theme.FG
        painter.setPen(QtGui.QColor(color))
        text = index.data(QtCore.Qt.DisplayRole) or ""
        rect = option.rect.adjusted(6, 0, -4, 0)
        painter.drawText(rect, QtCore.Qt.AlignVCenter | QtCore.Qt.AlignLeft, str(text))
        painter.restore()


class StatusTextDelegate(QtWidgets.QStyledItemDelegate):
    """Generic 'color this cell's text based on its own value' delegate
    for plain ListTableModel columns (e.g. Servers Status column,
    Transfer Status column) — avoids needing a whole custom model just to
    get Online=green/Offline=red styling."""

    def __init__(self, color_fn, parent=None):
        super().__init__(parent)
        self._color_fn = color_fn

    def paint(self, painter: QtGui.QPainter, option, index):
        painter.save()
        if option.state & QtWidgets.QStyle.State_Selected:
            painter.fillRect(option.rect, QtGui.QColor(theme.SEL))
        text = index.data(QtCore.Qt.DisplayRole) or ""
        color = self._color_fn(text)
        painter.setPen(QtGui.QColor(color))
        rect = option.rect.adjusted(6, 0, -4, 0)
        painter.drawText(rect, QtCore.Qt.AlignVCenter | QtCore.Qt.AlignLeft, str(text))
        painter.restore()
