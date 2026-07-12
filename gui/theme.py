"""
gui/theme.py
────────────
Palette + QSS for the v23 PySide6 GUI. This is a straight port of the v22
Tkinter palette (see the old gui.py header) so the app looks like the
same product, just fast now. Nothing here touches sync_engine.
"""

BG          = "#060a10"
BG2         = "#0b121c"
BG3         = "#0f1826"
BORDER      = "#1c2a3d"
FG          = "#e8f1fb"
FG2         = "#7c93ad"
ACCENT      = "#39e0c8"
ACCENT_DIM  = "#1d6f64"
GREEN       = "#39e0c8"
RED         = "#ff5d5d"
GREY_UNKNOWN = "#3a4a5e"
YELLOW      = "#ffb454"
PURPLE      = "#9d8cff"
ORANGE      = "#ffb454"
TEAL        = "#4fd1e8"
SEL         = "#1f4173"

FONT_FAMILY_MONO = "Consolas, 'Cascadia Mono', 'Courier New', monospace"

STYLESHEET = f"""
* {{
    outline: none;
}}

QMainWindow, QWidget {{
    background-color: {BG};
    color: {FG};
    font-family: {FONT_FAMILY_MONO};
    font-size: 12px;
}}

QLabel[role="brand"] {{
    color: {ACCENT};
    font-size: 19px;
    font-weight: bold;
}}

QLabel[role="dim"] {{ color: {FG2}; }}
QLabel[role="heading"] {{ color: {ACCENT}; font-weight: bold; font-size: 13px; }}

QFrame[role="panel"] {{
    background-color: {BG2};
    border: 1px solid {BORDER};
    border-radius: 4px;
}}

QLineEdit, QComboBox, QPlainTextEdit, QTextEdit {{
    background-color: {BG3};
    color: {FG};
    border: 1px solid {BORDER};
    border-radius: 3px;
    padding: 4px 6px;
    selection-background-color: {SEL};
}}
QLineEdit:focus, QComboBox:focus {{ border: 1px solid {ACCENT}; }}
QComboBox QAbstractItemView {{
    background-color: {BG3};
    color: {FG};
    selection-background-color: {SEL};
    border: 1px solid {BORDER};
}}

QPushButton {{
    background-color: {ACCENT};
    color: #0d1117;
    border: none;
    border-radius: 3px;
    padding: 7px 14px;
    font-weight: bold;
}}
QPushButton:hover {{ background-color: #52e9d3; }}
QPushButton:pressed {{ background-color: #24a894; }}
QPushButton:disabled {{ background-color: {BORDER}; color: {FG2}; }}

QPushButton[variant="red"] {{ background-color: {RED}; color: #240202; }}
QPushButton[variant="red"]:hover {{ background-color: #ff7f7f; }}
QPushButton[variant="purple"] {{ background-color: {PURPLE}; color: #12081f; }}
QPushButton[variant="purple"]:hover {{ background-color: #b6a8ff; }}
QPushButton[variant="orange"] {{ background-color: {ORANGE}; color: #241200; }}
QPushButton[variant="orange"]:hover {{ background-color: #ffc87d; }}
QPushButton[variant="teal"] {{ background-color: {TEAL}; color: #04191f; }}
QPushButton[variant="teal"]:hover {{ background-color: #7fe0f0; }}
QPushButton[variant="ghost"] {{
    background-color: {BG3}; color: {FG};
    border: 1px solid {BORDER};
}}
QPushButton[variant="ghost"]:hover {{ background-color: #16233a; }}

QTabWidget::pane {{ border: 1px solid {BORDER}; top: -1px; }}
QTabBar::tab {{
    background: {BG3};
    color: {FG2};
    padding: 9px 18px;
    font-weight: bold;
    border: none;
    margin-right: 2px;
}}
QTabBar::tab:selected {{ background: {BG2}; color: {ACCENT}; }}
QTabBar::tab:disabled {{ color: #3a4658; }}

QHeaderView::section {{
    background-color: {BG2};
    color: {ACCENT};
    padding: 6px;
    border: none;
    border-bottom: 1px solid {BORDER};
    font-weight: bold;
}}
QTableView {{
    background-color: {BG3};
    alternate-background-color: #0d1523;
    gridline-color: {BORDER};
    color: {FG};
    border: 1px solid {BORDER};
    selection-background-color: {SEL};
    selection-color: {FG};
}}
QTableView::item {{ padding: 3px; }}

QScrollBar:vertical {{
    background: {BG2}; width: 12px; margin: 0;
}}
QScrollBar::handle:vertical {{
    background: {BORDER}; min-height: 24px; border-radius: 5px;
}}
QScrollBar::handle:vertical:hover {{ background: {ACCENT_DIM}; }}
QScrollBar::add-line:vertical, QScrollBar::sub-line:vertical {{ height: 0; }}

QScrollBar:horizontal {{
    background: {BG2}; height: 12px; margin: 0;
}}
QScrollBar::handle:horizontal {{
    background: {BORDER}; min-width: 24px; border-radius: 5px;
}}

QStatusBar {{
    background-color: {BG3};
    color: {FG2};
    border-top: 1px solid {BORDER};
}}
QStatusBar QLabel {{ padding: 0 10px; }}

QCheckBox::indicator {{
    width: 15px; height: 15px;
    border: 1px solid {BORDER};
    background: {BG3};
    border-radius: 2px;
}}
QCheckBox::indicator:checked {{ background: {ACCENT}; border: 1px solid {ACCENT}; }}

QRadioButton {{ padding: 2px 4px; }}
QRadioButton::indicator {{
    width: 12px; height: 12px;
    border-radius: 7px;
    border: 1px solid {BORDER};
    background: {BG3};
}}
QRadioButton::indicator:checked {{ background: {ACCENT}; border: 1px solid {ACCENT}; }}

QSplitter::handle {{ background-color: {BORDER}; }}
"""
