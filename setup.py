"""
setup.py
────────
Auto-setup that runs ONCE on first launch (or when forced).
  1. Checks Python version  ≥ 3.9
  2. Installs missing pip packages  (firebase-admin)
  3. Copies bundled serviceAccountKey.json into app folder if not present
  4. Creates all required directories
  5. Writes a  .setup_done  marker so it never re-runs unless deleted

Returns True if everything is ready, False if a fatal problem was found.
"""

import sys
import subprocess
import importlib
import shutil
from pathlib import Path

import debug_logger as log

APP_DIR    = Path(__file__).parent.resolve()
MARKER     = APP_DIR / ".setup_done"
KEY_FILE   = APP_DIR / "serviceAccountKey.json"
BUNDLED_KEY = APP_DIR / "serviceAccountKey.json"   # same location, shipped with zip

REQUIRED_PACKAGES = [
    ("firebase_admin", "firebase-admin"),
]


def run(force: bool = False) -> bool:
    """Run setup.  Returns True = OK to proceed, False = fatal error."""
    log.section("SETUP CHECK")
    log.info(f"App directory : {APP_DIR}")
    log.info(f"Python version: {sys.version}")
    log.info(f"Platform      : {sys.platform}")

    # ── 1. Python version ─────────────────────────────────────────────────────
    if sys.version_info < (3, 9):
        log.error(f"Python 3.9+ required. You have {sys.version_info.major}.{sys.version_info.minor}")
        return False
    log.info(f"Python version OK: {sys.version_info.major}.{sys.version_info.minor}")

    # ── 2. Skip if already done ────────────────────────────────────────────────
    if MARKER.exists() and not force:
        log.info("Setup marker found – skipping package install (delete .setup_done to redo)")
        _ensure_dirs()
        return True

    # ── 3. Install packages ────────────────────────────────────────────────────
    all_ok = True
    for import_name, pip_name in REQUIRED_PACKAGES:
        log.info(f"Checking package: {pip_name}")
        if _is_installed(import_name):
            log.info(f"  ✓ {pip_name} already installed")
        else:
            log.info(f"  Installing {pip_name} via pip…")
            ok = _pip_install(pip_name)
            if ok:
                log.info(f"  ✓ {pip_name} installed successfully")
            else:
                log.error(f"  ✗ Failed to install {pip_name}")
                all_ok = False

    # ── 4. Directories ────────────────────────────────────────────────────────
    _ensure_dirs()

    # ── 5. Write marker ───────────────────────────────────────────────────────
    if all_ok:
        MARKER.write_text("Setup completed successfully.\n")
        log.info("Setup marker written – won't run again unless you delete .setup_done")
    else:
        log.warning("Setup completed with errors – check log above")

    return True   # return True even on pip failure; app can run without Firebase


def _is_installed(import_name: str) -> bool:
    try:
        importlib.import_module(import_name)
        return True
    except ImportError:
        return False


def _pip_install(package: str) -> bool:
    try:
        result = subprocess.run(
            [sys.executable, "-m", "pip", "install", package, "--quiet"],
            capture_output=True, text=True, timeout=120,
        )
        log.debug(f"pip stdout: {result.stdout.strip()}")
        if result.returncode != 0:
            log.error(f"pip stderr: {result.stderr.strip()}")
        return result.returncode == 0
    except subprocess.TimeoutExpired:
        log.error(f"pip install timed out for {package}")
        return False
    except Exception as e:
        log.error(f"pip install exception: {e}", exc_info=True)
        return False


def _ensure_dirs():
    from pathlib import Path
    dirs = [
        APP_DIR / "Server",
        APP_DIR / "Server" / "Offline_To_Change",
        APP_DIR / "logs",
    ]
    for d in dirs:
        d.mkdir(parents=True, exist_ok=True)
        log.debug(f"Dir ensured: {d}")
    log.info("All required directories are present")
