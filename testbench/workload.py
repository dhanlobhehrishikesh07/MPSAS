"""
testbench/workload.py
──────────────────────
Real workload generators for the test bench. These write and read actual
bytes on actual disk and burn actual CPU cycles — the goal is to feed
sync_engine.gate/state/throttle_monitor real measured latencies instead of
hand-picked numbers, which is the main gap between this bench and the
pure-logic simulation in tests/test_throttle_monitor_section4b.py.

Still not a substitute for genuinely different hardware (see that file's
and this package's honesty notes) — a "low-spec" here is this same machine
with synthetic CPU contention added, not a different CPU/disk/thermal
envelope. Good enough for tuning AIMD constants locally; not good enough
to sign off CAUTION_REFERENCE.md rule #11 by itself.
"""
import os
import random
import shutil
import threading
import time
from pathlib import Path


def make_small_files(dir_path: Path, count: int, min_kb: int = 1, max_kb: int = 50):
    """Writes `count` real small files with random sizes/content under
    dir_path. Returns list of (path, size_bytes).
    """
    dir_path.mkdir(parents=True, exist_ok=True)
    out = []
    for i in range(count):
        size = random.randint(min_kb, max_kb) * 1024
        p = dir_path / f"file_{i:06d}.bin"
        with open(p, "wb") as f:
            f.write(os.urandom(min(size, 4096)))   # small header of real random bytes
            remaining = size - min(size, 4096)
            if remaining > 0:
                f.write(b"\0" * remaining)          # rest zero-filled, keeps generation fast
        out.append((p, size))
    return out


def make_huge_file(path: Path, size_mb: int, chunk_mb: int = 4):
    """Writes one real file of size_mb megabytes, chunk_mb at a time (same
    order of magnitude as sync_engine.config.CHUNK_SIZE's 10MB chunking),
    so read-back timing below resembles real chunked transfer I/O.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    chunk = os.urandom(chunk_mb * 1024 * 1024)
    written = 0
    target = size_mb * 1024 * 1024
    with open(path, "wb") as f:
        while written < target:
            n = min(len(chunk), target - written)
            f.write(chunk[:n])
            written += n
    return path, written


def timed_chunk_write_read(path: Path, data: bytes):
    """Writes then reads back `data` at `path`, returning
    (write_latency_ms, read_latency_ms, ok). This is the "real sensor
    reading" fed into gate.record_sample()/report_chunk_result() in place
    of a fabricated latency number.
    """
    t0 = time.monotonic()
    try:
        with open(path, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        write_ms = (time.monotonic() - t0) * 1000.0
        t1 = time.monotonic()
        with open(path, "rb") as f:
            _ = f.read()
        read_ms = (time.monotonic() - t1) * 1000.0
        return write_ms, read_ms, True
    except OSError:
        return None, None, False


class CpuLoadInjector:
    """Context manager that busy-loops on `extra_threads` background
    threads to create REAL CPU contention on this machine — the bench's
    stand-in for "deliberately underpowered hardware" (test 4) without a
    second physical box. Stops cleanly on exit; safe to nest with the
    huge-payload/small-burst generators above.
    """
    def __init__(self, extra_threads: int = 0):
        self.extra_threads = extra_threads
        self._stop = threading.Event()
        self._threads = []

    def _spin(self):
        while not self._stop.is_set():
            # Cheap, allocation-free busy work — just wastes cycles.
            x = 0
            for _ in range(200_000):
                x += 1
            if self._stop.is_set():
                break

    def __enter__(self):
        self._stop.clear()
        self._threads = [threading.Thread(target=self._spin, daemon=True)
                          for _ in range(self.extra_threads)]
        for t in self._threads:
            t.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        for t in self._threads:
            t.join(timeout=2.0)
        self._threads = []


def cleanup(*dir_paths: Path):
    for d in dir_paths:
        shutil.rmtree(d, ignore_errors=True)
