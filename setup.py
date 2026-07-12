"""
setup.py
────────
One Click Server – Phase 2 Setup / Dependency Installer.

Runs once on first launch (or whenever a package is missing).
Installs all required packages for Phase 2 including Google Drive API.
"""

import sys
import subprocess
import importlib

import debug_logger as log

REQUIRED_PACKAGES = [
    ("firebase_admin",           "firebase-admin"),
    ("google.oauth2.credentials","google-auth"),
    ("google_auth_oauthlib",     "google-auth-oauthlib"),
    ("google.auth.transport",    "google-auth-httplib2"),
    ("googleapiclient",          "google-api-python-client"),
    ("watchdog",                 "watchdog"), # ADDED: For event-driven OS watching
    ("psutil",                   "psutil"),
    ("PySide6",                  "PySide6"),   # v23: Qt GUI (replaces Tkinter)
]

def _is_installed(import_name: str) -> bool:
    log.debug(f"[Setup:Check] probing import '{import_name}'")
    try:
        importlib.import_module(import_name)
        log.debug(f"[Setup:Check] '{import_name}' import OK")
        return True
    except ImportError:
        log.debug(f"[Setup:Check] '{import_name}' not importable")
        return False


def _install(pkg_name: str):
    print(f"  Installing {pkg_name}...")
    log.info(f"[Setup:Install] installing '{pkg_name}' via pip")
    try:
        subprocess.check_call(
            [sys.executable, "-m", "pip", "install", "--quiet", pkg_name],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except Exception:
        log.error(f"[Setup:Install] pip install failed for '{pkg_name}'", exc_info=True)
        raise
    print(f"  ✓ {pkg_name} installed")
    log.info(f"[Setup:Install] '{pkg_name}' installed successfully")


def run():
    print("=== One Click Server Phase 2 – Dependency Check ===")
    log.section("SETUP: DEPENDENCY CHECK")
    all_ok = True
    for import_name, pkg_name in REQUIRED_PACKAGES:
        if _is_installed(import_name):
            print(f"  ✓ {pkg_name}")
        else:
            print(f"  ✗ {pkg_name} missing – installing…")
            log.warning(f"[Setup:Check] '{pkg_name}' missing — attempting install")
            try:
                _install(pkg_name)
            except Exception as e:
                print(f"  ERROR: Could not install {pkg_name}: {e}")
                log.error(f"[Setup:Install] Could not install {pkg_name}: {e}", exc_info=True)
                all_ok = False

    # Check Python version
    if sys.version_info < (3, 10):
        print(f"  WARNING: Python 3.10+ recommended. Current: {sys.version}")
        log.warning(f"[Setup:Version] Python 3.10+ recommended. Current: {sys.version}")

    print("=== Setup complete ===" if all_ok else "=== Setup complete (some errors) ===")
    if all_ok:
        log.info("[Setup:Result] dependency check complete — all packages OK")
    else:
        log.warning("[Setup:Result] dependency check complete — one or more packages failed to install")


if __name__ == "__main__":
    run()