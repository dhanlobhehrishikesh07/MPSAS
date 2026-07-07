"""
sync_engine.utils
───────────────────
Layer L0 — Foundation. Pure helper functions with no internal dependencies:
timestamps, file hashing, and a live CPU/RAM headroom reading. Anything in
here is safe to import from every other layer.

LOGGING NOTE: _sha256() is the function that performs the receiver-side
"hash OK?" integrity check referenced throughout the engine (apply_ops.py
compares the sender's advertised hash against this function's output once
a file finishes downloading). Every step of that computation is logged
here so a corrupted/mismatched file can be traced back to exactly which
chunk-read iteration, timing, or throttle decision was involved.
"""
import hashlib
import time
import datetime
from pathlib import Path
import psutil
import debug_logger as log


def _get_system_headroom() -> float:
    log.debug("[Utils] _get_system_headroom: sampling CPU/RAM ...")
    try:
        cpu = psutil.cpu_percent(interval=None)
        mem = psutil.virtual_memory().percent
        score = 1.0 - max(cpu / 100.0, (mem - 60) / 40.0 if mem > 60 else 0)
        score = max(0.0, min(1.0, score))
        log.debug(f"[Utils] _get_system_headroom: cpu={cpu:.1f}% mem={mem:.1f}% -> headroom={score:.3f}")
        return score
    except Exception as e:
        log.warning(f"[Utils] _get_system_headroom: psutil read failed ({e}) — defaulting to 0.5")
        return 0.5


def _sha256(path: Path) -> str:
    """Hash a file on disk. Used both when the SENDER first indexes a file
    (to advertise its hash in the inventory/journal) and when the RECEIVER
    finishes downloading a file (to verify integrity before accepting it).
    Every call logs which of those two contexts triggered it isn't known
    here — the caller's own log lines around this call establish that — but
    every internal step (throttle decision, read progress, final digest) is
    logged so the two cases are distinguishable by timestamp/thread in the
    combined log file.
    """
    t_start = time.monotonic()
    log.debug(f"[Hash] START sha256 for: {path}")

    headroom = _get_system_headroom()
    if headroom < 0.15:
        sleep_t = min(0.3, (0.15 - headroom) * 2.0)
        log.debug(f"[Hash][Zone 2] Dynamic Guard: headroom={headroom:.2f} < 0.15 threshold. "
                  f"Throttling {sleep_t:.2f}s before hashing {path.name}")
        time.sleep(sleep_t)
    else:
        log.debug(f"[Hash] Headroom OK ({headroom:.2f}) — no throttle needed for {path.name}")

    h = hashlib.sha256()
    bytes_read   = 0
    chunk_count  = 0
    try:
        if not path.exists():
            log.error(f"[Hash] Path does not exist, cannot hash: {path}")
            return h.hexdigest()

        file_size = path.stat().st_size
        log.debug(f"[Hash] Opening {path.name} for reading ({file_size} bytes on disk)")

        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(65536), b""):
                h.update(chunk)
                bytes_read  += len(chunk)
                chunk_count += 1
                if chunk_count % 100 == 0:
                    log.debug(f"[Hash] {path.name}: {bytes_read}/{file_size} bytes hashed "
                              f"({chunk_count} chunks so far)")

        digest   = h.hexdigest()
        duration = time.monotonic() - t_start
        log.info(f"[Hash] DONE sha256 for {path.name}: {digest} "
                 f"({bytes_read} bytes, {chunk_count} chunks, {duration:.3f}s)")
        return digest

    except Exception as e:
        duration = time.monotonic() - t_start
        log.error(f"[Hash] FAILED to hash {path} after {bytes_read} bytes "
                  f"({duration:.3f}s elapsed): {e}", exc_info=True)
        return h.hexdigest()


def _now() -> str:
    # NOTE: deliberately NOT logged — this is a hot-path timestamp getter
    # called dozens of times per operation (every journal/transfer/inventory
    # write). Logging every call would flood the log file without adding
    # diagnostic value. The *callers* that use this value log it as part of
    # their own operation record instead.
    return datetime.datetime.now().isoformat(timespec="seconds")


def _now_ts() -> int:
    # See note on _now() above — same reasoning, same exemption.
    return int(time.time())
