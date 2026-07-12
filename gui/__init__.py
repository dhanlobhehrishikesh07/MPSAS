"""
gui/  (v23)
────────────
PySide6 replacement for the old single-file gui.py (Tkinter, v22).

main.py does `from gui import main; main()` — unchanged from v22, because
gui.py used to be a module and is now a package with the same public
surface (just this one function). Nothing outside this package needed to
change for the GUI rewrite: sync_engine/, core.py, threads.py,
icl_loader.py, command_center.py, system_actions.py, icl_handlers/,
scl_handlers/, initiator.py, and main.py itself are all byte-for-byte
identical to v22 (see CHANGES_v23.md). main.py's fatal-error fallback
still uses stdlib tkinter on purpose — it's the one piece of UI code that
has to work even if the PySide6 import itself is what failed.
"""
from .app import main

__all__ = ["main"]
