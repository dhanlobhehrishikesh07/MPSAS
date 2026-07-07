"""
sync_engine.utils
───────────────────
Layer L0 — Foundation. Pure helper functions with no internal dependencies:
timestamps, file hashing, and a live CPU/RAM headroom reading. Anything in
here is safe to import from every other layer.
"""
import hashlib
import time
import datetime
from pathlib import Path
import psutil
import debug_logger as log

def _get_system_headroom() -> float:
    try:
        cpu = psutil.cpu_percent(interval=None)
        mem = psutil.virtual_memory().percent
        score = 1.0 - max(cpu / 100.0, (mem - 60) / 40.0 if mem > 60 else 0)
        return max(0.0, min(1.0, score))
    except Exception:
        return 0.5

def _sha256(path: Path) -> str:
    headroom = _get_system_headroom()
    if headroom < 0.15:
        sleep_t = min(0.3, (0.15 - headroom) * 2.0)
        log.debug(f"[Zone 2] Dynamic Guard: headroom={headroom:.2f}. Throttling {sleep_t:.2f}s")
        time.sleep(sleep_t)

    h = hashlib.sha256()
    try:
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(65536), b""):
                h.update(chunk)
    except Exception as e:
        log.error(f"[Hash] Failed to hash {path}: {e}")
    return h.hexdigest()

def _now() -> str:
    return datetime.datetime.now().isoformat(timespec="seconds")

def _now_ts() -> int:
    return int(time.time())

