"""
debug_logger.py — v25
──────────────────────
HIGH-END SERVER OPTIMIZED LOGGER — Dispatcher Architecture

This is a targeted fix, implemented per
MPSAS_Logging_Pipeline_Fix_Guide.md (§4, §5.1). It changes ONLY what happens
after a `logger.debug(...)` call — every call site anywhere in sync_engine/*
or gui.py is untouched.

What changed vs v24:
  • v24: every log call fanned out synchronously, on the CALLING thread, to
    a FileHandler (write + flush to disk — slow, blocking) *and* a queue
    handler (fast). Sync-engine worker threads were paying for a blocking
    disk flush on their own hot path, on every single log line.
  • v25: worker threads now ONLY do a non-blocking enqueue
    (logging.handlers.QueueHandler → `_ingest_queue`). A single dedicated
    background thread ("the dispatcher") owns the real FileHandler, and:
        1. drains the ingestion queue,
        2. writes + flushes to disk in BATCHES (every _FLUSH_MAX_LINES
           records or every _FLUSH_INTERVAL_S seconds, whichever comes
           first — never "only when convenient"),
        3. forwards the SAME batch, in the SAME order, to `log_queue`
           (the pre-existing GUI-facing queue gui.py already polls).

Guarantees preserved (see design doc §3):
  • Zero data loss: batching changes FLUSH TIMING only. Every record that
    reaches the ingestion queue is written to disk, in order, eventually —
    nothing is sampled, truncated, or dropped. Only a hard crash (power
    loss / kill -9) between two scheduled flushes could lose the last
    fraction-of-a-second of not-yet-flushed lines — the same trade every
    production async logging pipeline makes (Log4j AsyncAppender, Serilog,
    syslog). Flush-on-shutdown (see stop_dispatcher()) covers the normal
    close path so a clean exit never loses the tail of a burst.
  • Strict ordering: exactly one thread (the dispatcher) ever drains the
    ingestion queue and ever writes to disk. No two threads race on it.
  • Disk-before-GUI: within one batch, the write-to-disk step always
    completes before that same batch is forwarded to the GUI queue.
  • Sync engine priority: worker threads never wait on disk I/O and never
    wait on the GUI. The only thing they touch is a `queue.Queue.put`.
  • `log_queue` (the GUI-facing queue) keeps its original name, shape, and
    unbounded (maxsize=0) contract — gui.py's `_poll_log()` doesn't need to
    know any of the above happened; it just now also caps how much it
    drains per Tk tick (see gui.py v25 changes, Item 2).
"""

import atexit
import logging
import logging.handlers
import queue
import sys
import threading
import time
from pathlib import Path
from typing import Optional

# ── Locate log folder ─────────────────────────────────────────────────────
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

# ── GUI-facing queue (unchanged contract — gui.py reads dicts off this) ───
# maxsize=0 → unbounded, intentional. gui.py's own _poll_log() now caps how
# much it drains per tick (v25 Item 2), so an unbounded queue here never
# translates into an unbounded GUI stall the way it used to.
log_queue: queue.Queue = queue.Queue(maxsize=0)

# ── Ingestion queue: the ONLY thing a logger call touches synchronously ──
# maxsize=0 (unbounded) so sync-engine / GUI worker threads are NEVER
# blocked writing here, even mid-burst. Do NOT add a maxsize "for safety"
# without re-reading design doc §2.3 / §3 — this is intentional.
_ingest_queue: queue.Queue = queue.Queue(maxsize=0)

_FMT = logging.Formatter(
    fmt="%(asctime)s | %(levelname)-8s | %(module)-22s | %(funcName)-28s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

_COLORS = {
    "DEBUG":    "#7ecfff",
    "INFO":     "#a8ff78",
    "WARNING":  "#ffe066",
    "ERROR":    "#ff6b6b",
    "CRITICAL": "#ff3333",
}


class _ManualFlushFileHandler(logging.FileHandler):
    """
    Byte-for-byte a logging.FileHandler, except it never flushes on its own.
    logging.FileHandler.emit() normally calls self.flush() after every single
    write — that per-line flush is exactly the blocking disk I/O this fix
    removes from worker threads. Here, flush() is a deliberate no-op; the
    dispatcher thread below is the only thing that ever calls real_flush(),
    and it does so once per BATCH, not once per line.
    """
    def flush(self):
        pass  # managed explicitly by the dispatcher — see real_flush()

    def real_flush(self):
        super().flush()


# 1. The real file handler — owned exclusively by the dispatcher thread.
#    No other thread ever touches this object.
try:
    _fh = _ManualFlushFileHandler(LOG_FILE, mode="a", encoding="utf-8", delay=False)
    _fh.setFormatter(_FMT)
    _fh.setLevel(logging.DEBUG)
except Exception as _e:
    print(f"[CRITICAL] Could not open log file {LOG_FILE}: {_e}")
    _fh = None

# 2. Root logger. Every log.debug()/.info()/etc. call anywhere in the app
#    (sync_engine/*, gui.py, everything) hits ONLY the QueueHandler below —
#    a stdlib, non-blocking, thread-safe enqueue. This is the entire cost
#    now paid on the calling thread.
logger = logging.getLogger("OCS")
logger.setLevel(logging.DEBUG)
logger.propagate = False

_qh = logging.handlers.QueueHandler(_ingest_queue)
_qh.setLevel(logging.DEBUG)
logger.addHandler(_qh)

# 3. CMD console — unchanged from v24. CRITICAL only, to keep the terminal
#    buffer empty and avoid Windows QuickEdit-mode pauses on the calling
#    thread. (This still runs on the calling thread, same as v24, but at
#    CRITICAL level it fires rarely enough that it was never the freeze
#    source — the design doc scopes this fix to the FileHandler + GUI path.)
_ch = logging.StreamHandler(sys.stdout)
_ch.setFormatter(_FMT)
_ch.setLevel(logging.CRITICAL)
logger.addHandler(_ch)


# ── The dispatcher thread ─────────────────────────────────────────────────
# The ONE and ONLY thread that ever reads _ingest_queue, writes to disk, or
# forwards records into log_queue. This is what makes ordering guarantees
# and the "disk before GUI" guarantee (design doc §3 item 4/5, §4.3) hold.
_FLUSH_MAX_LINES  = 200   # flush after this many buffered records...
_FLUSH_INTERVAL_S = 0.25  # ...or after this long, whichever comes first.
_POLL_TIMEOUT_S   = 0.05  # how often the dispatcher wakes to check the clock

_stop_event = threading.Event()
_dispatcher_thread: Optional[threading.Thread] = None


def _dispatch_batch(batch: list) -> None:
    """Write a batch to disk FIRST, then forward the same batch to the GUI
    queue SECOND. Never reversed — see design doc §4.3 / §6."""
    if not batch:
        return

    # 1) Disk — every record in the batch, then ONE flush for the whole batch.
    if _fh is not None:
        for record in batch:
            try:
                _fh.emit(record)
            except Exception:
                pass
        try:
            _fh.real_flush()
        except Exception:
            pass

    # 2) GUI — same batch, same order, forwarded only after step 1 completed.
    for record in batch:
        try:
            log_queue.put_nowait({
                "msg":   _FMT.format(record),
                "color": _COLORS.get(record.levelname, "#ffffff"),
                "level": record.levelname,
            })
        except Exception:
            pass


def _dispatcher_loop() -> None:
    batch: list = []
    last_flush = time.monotonic()

    while True:
        try:
            record = _ingest_queue.get(timeout=_POLL_TIMEOUT_S)
        except queue.Empty:
            record = None

        if record is not None:
            batch.append(record)

        now = time.monotonic()
        size_hit         = len(batch) >= _FLUSH_MAX_LINES
        interval_elapsed = (now - last_flush) >= _FLUSH_INTERVAL_S
        shutting_down    = _stop_event.is_set() and _ingest_queue.empty()

        if batch and (size_hit or interval_elapsed or shutting_down):
            _dispatch_batch(batch)
            batch = []
            last_flush = now

        if shutting_down and not batch:
            break

    # Safety net: anything that slipped in during the shutdown race.
    drained = []
    try:
        while True:
            drained.append(_ingest_queue.get_nowait())
    except queue.Empty:
        pass
    if drained:
        _dispatch_batch(drained)


def start_dispatcher() -> None:
    """Idempotent — safe to call more than once."""
    global _dispatcher_thread
    if _dispatcher_thread is not None and _dispatcher_thread.is_alive():
        return
    _stop_event.clear()
    _dispatcher_thread = threading.Thread(
        target=_dispatcher_loop, name="OCS-LogDispatcher", daemon=True
    )
    _dispatcher_thread.start()


def stop_dispatcher(timeout: float = 5.0) -> None:
    """
    Flush-on-shutdown (mandatory — design doc §5.1). Call this explicitly
    from the app's exit path (gui.py's WM_DELETE_WINDOW handler, i.e.
    _on_close()) so a normal close always flushes the full backlog to disk
    before the process exits. Also registered via atexit as a safety net.
    """
    _stop_event.set()
    if _dispatcher_thread is not None:
        _dispatcher_thread.join(timeout=timeout)


start_dispatcher()
atexit.register(stop_dispatcher)


# ── Convenience wrappers — unchanged signatures, unchanged call sites ────
def debug(msg, *a, **kw):    logger.debug(msg, *a, **kw)
def info(msg, *a, **kw):     logger.info(msg, *a, **kw)
def warning(msg, *a, **kw):  logger.warning(msg, *a, **kw)
def error(msg, *a, **kw):    logger.error(msg, *a, **kw)
def critical(msg, *a, **kw): logger.critical(msg, *a, **kw)

def section(title: str):
    bar = "─" * 64
    logger.info(f"\n{bar}\n  {title}\n{bar}")
