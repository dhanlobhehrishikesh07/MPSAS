"""gui/theme.py -- shared colors/fonts so every widget looks consistent."""

BG = "#0f1420"
PANEL_BG = "#161d2e"
PANEL_BG_ALT = "#1c2438"
GRID = "#26314a"
TEXT = "#e6ecf5"
TEXT_DIM = "#8a94ac"
ACCENT = "#4fd1c5"
ACCENT_DIM = "#2a6f68"
OK_GREEN = "#3ddc84"
WARN_YELLOW = "#f5c04a"
BAD_RED = "#ff5d5d"
HOLD_BLUE = "#5b8def"
PIPE_COLOR = "#2b3550"
PIPE_EDGE = "#3c4a6e"
KNOB_BODY = "#242e47"

FONT_UI = ("Segoe UI", 9)
FONT_UI_BOLD = ("Segoe UI", 9, "bold")
FONT_MONO = ("Consolas", 9)
FONT_MONO_SM = ("Consolas", 8)
FONT_TITLE = ("Segoe UI", 11, "bold")
FONT_GAUGE = ("Consolas", 10, "bold")
FONT_GAUGE_SM = ("Consolas", 7)

GATE_COLOR_CYCLE = ["#4fd1c5", "#f5a25d", "#c792ea", "#5b8def", "#f57ea0", "#87d37c"]


def gate_color(index: int) -> str:
    return GATE_COLOR_CYCLE[index % len(GATE_COLOR_CYCLE)]


def action_color(action):
    if action == "decrease":
        return BAD_RED
    if action == "increase":
        return OK_GREEN
    if action == "hold":
        return HOLD_BLUE
    return TEXT_DIM
