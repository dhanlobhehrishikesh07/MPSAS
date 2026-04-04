"""
main.py
───────
One Click Server – Entry point.

On EVERY launch:
  1. Logger starts immediately (writes to logs/server_debug.log)
  2. Setup runs: checks Python version, installs firebase-admin if missing,
     ensures all directories exist.
  3. serviceAccountKey.json is auto-detected next to main.py
  4. GUI launches.

Run:  python main.py
  or: double-click run.bat  (Windows)
"""

import sys
import os
import traceback
from pathlib import Path

# ── Make sure the app folder is always in sys.path ────────────────────────────
# This is critical when running from a different working directory
_APP_DIR = Path(__file__).parent.resolve()
if str(_APP_DIR) not in sys.path:
    sys.path.insert(0, str(_APP_DIR))

# ── Change CWD to app folder so all relative paths work ───────────────────────
os.chdir(str(_APP_DIR))

# ── Logger (no external dependencies) ────────────────────────────────────────
import debug_logger as log

log.section("APPLICATION BOOT")
log.info(f"Python : {sys.version}")
log.info(f"App dir: {_APP_DIR}")
log.info(f"CWD    : {os.getcwd()}")
log.info(f"Platform: {sys.platform}")

# ── Setup (installs packages if needed) ──────────────────────────────────────
try:
    import setup as _setup
    _setup.run()
except Exception as _e:
    log.error(f"Setup error: {_e}", exc_info=True)
    # Don't abort – Tkinter may still work without firebase-admin

# ── Launch GUI ────────────────────────────────────────────────────────────────
try:
    from gui import main
    main()
except Exception as _fatal:
    # Last-resort: show a plain messagebox if Tkinter is available
    msg = f"Fatal error starting One Click Server:\n\n{traceback.format_exc()}"
    log.critical(msg)
    try:
        import tkinter as _tk
        from tkinter import messagebox as _mb
        _root = _tk.Tk(); _root.withdraw()
        _mb.showerror("One Click Server – Fatal Error", msg)
        _root.destroy()
    except Exception:
        print(msg, file=sys.stderr)
    sys.exit(1)
