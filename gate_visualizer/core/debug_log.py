"""
core/debug_log.py

The visualizer's OWN debug log -- fully separate from the MPSAS server_debug.log
files it reads. Every parse run, GUI action, and error gets written here so a
misbehaving visualization can be diagnosed without touching the source logs.

Log file: ./logs/visualizer_debug.log (rotates at 5MB x 3 backups)
"""

import logging
import logging.handlers
import os
import sys

APP_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG_DIR = os.path.join(APP_DIR, "logs")
LOG_FILE = os.path.join(LOG_DIR, "visualizer_debug.log")

_logger = None


def get_logger() -> logging.Logger:
    """Return the singleton logger for the whole application."""
    global _logger
    if _logger is not None:
        return _logger

    os.makedirs(LOG_DIR, exist_ok=True)

    logger = logging.getLogger("mpsas_visualizer")
    logger.setLevel(logging.DEBUG)
    logger.propagate = False

    fmt = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(threadName)-12s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    file_handler = logging.handlers.RotatingFileHandler(
        LOG_FILE, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8"
    )
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(fmt)
    logger.addHandler(file_handler)

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(fmt)
    logger.addHandler(console_handler)

    logger.info("=" * 66)
    logger.info("MPSAS MultiGate Visualizer starting up. Log file: %s", LOG_FILE)
    logger.info("=" * 66)

    _logger = logger
    return logger
