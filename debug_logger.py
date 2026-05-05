"""
debug_logger.py
───────────────
HIGH-END SERVER OPTIMIZED LOGGER
  • Append-only Infinite Storage: No rotation, no data neglection[cite: 11].
  • Unbounded Queue: Captures 100% of high-velocity bursts in RAM[cite: 17].
  • Performance Silencing: CMD window limited to CRITICAL to prevent OS freezes[cite: 11, 14].
"""

import logging
import queue
import sys
from pathlib import Path

# ── Locate log folder ─────────────────────────────────────────────────────────
APP_DIR  = Path(__file__).parent.resolve()
LOG_DIR  = APP_DIR / "logs"
LOG_FILE = LOG_DIR / "server_debug.log"

try:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
except Exception:
    import tempfile
    LOG_DIR  = Path(tempfile.gettempdir()) / "OneClickServer_logs"
    LOG_FILE = LOG_DIR / "server_debug.log"
    LOG_DIR.mkdir(parents=True, exist_ok=True)

# ── UNBOUNDED RAM BUFFER (No Compromise) ──────────────────────────────────────
# maxsize=0 allows the queue to grow as large as needed during file floods[cite: 11, 17].
log_queue: queue.Queue = queue.Queue(maxsize=0)

class _QueueHandler(logging.Handler):
    COLORS = {
        "DEBUG":    "#7ecfff",
        "INFO":     "#a8ff78",
        "WARNING":  "#ffe066",
        "ERROR":    "#ff6b6b",
        "CRITICAL": "#ff3333",
    }
    def emit(self, record):
        try:
            msg = self.format(record)
            # put_nowait ensures the Sync Threads never block on a UI refresh[cite: 11, 17].
            log_queue.put_nowait({
                "msg":   msg,
                "color": self.COLORS.get(record.levelname, "#ffffff"),
                "level": record.levelname,
            })
        except Exception:
            pass 

# ── Build the root logger ───────────────────────────────────────────────────────
_FMT = logging.Formatter(
    fmt="%(asctime)s | %(levelname)-8s | %(module)-22s | %(funcName)-28s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger("OCS")
logger.setLevel(logging.DEBUG)
logger.propagate = False

# 1. PRIMARY SOURCE: Append-only File (Infinite Duration)[cite: 11, 17]
try:
    # We use FileHandler instead of RotatingFileHandler to ensure sequential writes
    # and no data deletion for the entire duration the system is running[cite: 11].
    _fh = logging.FileHandler(LOG_FILE, mode='a', encoding="utf-8", delay=False)
    _fh.setFormatter(_FMT)
    _fh.setLevel(logging.DEBUG)
    logger.addHandler(_fh)
except Exception as _e:
    print(f"[CRITICAL] Could not open log file {LOG_FILE}: {_e}")

# 2. SECONDARY SOURCE: GUI Queue (Memory-First Ingestion)[cite: 11, 12, 18]
_qh = _QueueHandler()
_qh.setFormatter(_FMT)
_qh.setLevel(logging.DEBUG)
logger.addHandler(_qh)

# 3. TERTIARY SOURCE: CMD Console (QuickEdit Safety Filter)[cite: 11, 14, 22]
# Level set to CRITICAL to keep terminal buffer empty and prevent OS process pauses[cite: 22].
_ch = logging.StreamHandler(sys.stdout)
_ch.setFormatter(_FMT)
_ch.setLevel(logging.CRITICAL) 
logger.addHandler(_ch)

# ── Convenience wrappers ────────────────────────────────────────────────────────
def debug(msg, *a, **kw):    logger.debug(msg, *a, **kw)
def info(msg, *a, **kw):     logger.info(msg, *a, **kw)
def warning(msg, *a, **kw):  logger.warning(msg, *a, **kw)
def error(msg, *a, **kw):    logger.error(msg, *a, **kw)
def critical(msg, *a, **kw): logger.critical(msg, *a, **kw)

def section(title: str):
    bar = "─" * 64
    logger.info(f"\n{bar}\n  {title}\n{bar}")