"""
gui/tabs/debug_log.py — Live Debug Console.

debug_logger.py already does the hard part right: log_queue is a plain,
unbounded, thread-safe queue.Queue that every logger call anywhere in the
app (including sync_engine, on its own threads) pushes into via
put_nowait — so producers never block. Nothing here changes that; this
tab is just a different (faster) consumer of the same queue.

QPlainTextEdit.setMaximumBlockCount() replaces the old manual
"count lines, delete range 1.0-N.0" trimming — it's a built-in ring
buffer, cheaper and correct by construction. Draining the whole queue in
one batch per poll (instead of one Tk widget insert per log line as they
arrive) is what keeps this fast even under a log burst.
"""
from PySide6 import QtCore, QtGui, QtWidgets

import debug_logger as log

from .. import theme, widgets


LEVEL_COLORS = {
    "DEBUG": theme.ACCENT, "INFO": theme.GREEN,
    "WARNING": theme.YELLOW, "ERROR": theme.RED, "CRITICAL": "#ff3333",
}


class DebugLogTab(QtWidgets.QWidget):
    def __init__(self, app):
        super().__init__()
        self.app = app
        self._entries: list[tuple[str, str]] = []
        self._autoscroll = True
        self._filter = "ALL"
        self._build()

        self._poll_timer = QtCore.QTimer(self)
        self._poll_timer.timeout.connect(self._poll_queue)
        self._poll_timer.start(150)

    def _build(self):
        root = QtWidgets.QVBoxLayout(self)
        root.setContentsMargins(0, 0, 0, 0)
        root.setSpacing(0)

        toolbar = QtWidgets.QFrame()
        toolbar.setStyleSheet(f"background:{theme.BG2};")
        tb = QtWidgets.QHBoxLayout(toolbar)
        tb.setContentsMargins(10, 8, 10, 8)
        tb.addWidget(widgets.heading("Live Debug Console"))
        tb.addSpacing(16)

        self._filter_group = QtWidgets.QButtonGroup(self)
        for lvl in ("ALL", "DEBUG", "INFO", "WARNING", "ERROR"):
            rb = QtWidgets.QRadioButton(lvl)
            rb.setChecked(lvl == "ALL")
            rb.toggled.connect(lambda checked, l=lvl: self._set_filter(l) if checked else None)
            self._filter_group.addButton(rb)
            tb.addWidget(rb)

        tb.addStretch(1)
        tb.addWidget(widgets.button("↕ Auto-scroll", self._toggle_scroll, "ghost"))
        tb.addWidget(widgets.button("📁 Open Log Dir", self._open_log_dir, "ghost"))
        tb.addWidget(widgets.button("📄 Open File", self._open_log_file, "ghost"))
        tb.addWidget(widgets.button("🗑 Clear", self._clear, "ghost"))
        root.addWidget(toolbar)

        self._text = QtWidgets.QPlainTextEdit()
        self._text.setReadOnly(True)
        self._text.setMaximumBlockCount(5000)
        self._text.setStyleSheet(f"background:#0a0e14; color:{theme.FG}; border:none;")
        root.addWidget(self._text, 1)

    def _set_filter(self, level):
        self._filter = level
        self._refilter()

    def _toggle_scroll(self):
        self._autoscroll = not self._autoscroll

    def _clear(self):
        self._entries.clear()
        self._text.clear()

    def _open_log_file(self):
        from .projects import _explorer
        _explorer(log.LOG_FILE)

    def _open_log_dir(self):
        from .projects import _explorer
        _explorer(log.LOG_DIR)

    def _poll_queue(self):
        """Drain the whole queue in one batch, then append once with
        updates disabled mid-batch — this is what keeps a burst of
        hundreds of log lines from causing hundreds of separate layout
        passes."""
        batch = []
        try:
            while True:
                batch.append(log.log_queue.get_nowait())
        except Exception:
            pass
        if not batch:
            return

        self._entries.extend((e["level"], e["msg"]) for e in batch)
        if len(self._entries) > 8000:
            self._entries = self._entries[-6000:]

        to_show = [e for e in batch if self._filter in ("ALL", e["level"])]
        if not to_show:
            return

        self._text.setUpdatesEnabled(False)
        cursor = self._text.textCursor()
        cursor.movePosition(QtGui.QTextCursor.End)
        for e in to_show:
            color = LEVEL_COLORS.get(e["level"], theme.FG)
            cursor.insertHtml(f'<span style="color:{color}">{_html_escape(e["msg"])}</span><br>')
        self._text.setUpdatesEnabled(True)
        if self._autoscroll:
            sb = self._text.verticalScrollBar()
            sb.setValue(sb.maximum())

    def _refilter(self):
        self._text.clear()
        self._text.setUpdatesEnabled(False)
        cursor = self._text.textCursor()
        for level, msg in self._entries:
            if self._filter != "ALL" and level != self._filter:
                continue
            color = LEVEL_COLORS.get(level, theme.FG)
            cursor.insertHtml(f'<span style="color:{color}">{_html_escape(msg)}</span><br>')
        self._text.setUpdatesEnabled(True)
        if self._autoscroll:
            sb = self._text.verticalScrollBar()
            sb.setValue(sb.maximum())


def _html_escape(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
