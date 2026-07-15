"""
testbench/fake_fleet_backend.py
────────────────────────────────
A tiny, dependency-free, cross-PROCESS fake Firebase backend for the test
bench. It exists for one reason: tests 6/7/8 (fleet thundering-herd, fault
injection, clock skew) need *multiple independent devices* coordinating
through the same shared pool. `tests/test_throttle_monitor_section4b.py`
proves the token-bucket/lease MATH is correct using an in-process fake and
sequential calls. This file goes one step further for local tuning: it lets
you point real, separate OS processes (real thread scheduling, real
wall-clock timing, real process-start jitter) at the same shared state, via
a JSON file + a simple cross-process lock, instead of hand-simulating
concurrency.

HONESTY NOTE (read this before trusting a bench "PASS"):
This is still not a real Firebase project and not real network latency.
It proves the SAME code path (fleet_client.py's real functions, unmodified)
behaves correctly under real multi-process race conditions and real
elapsed time — which is strictly more real than the in-process simulation
test — but it cannot reproduce genuine WAN round-trip variance, Firebase's
own transaction-retry behavior under contention, or true clock skew
(nothing here injects device-level NTP drift). Per CAUTION_REFERENCE.md
rule #11, closing the OUTSTANDING GATE still requires the actual protocol
in MPSAS_Real_Hardware_Test_Guide.md against a real Firebase project.
Use this bench to iterate quickly and catch regressions locally; use the
real-hardware guide for the sign-off.

Usage (mirrors tests/test_throttle_monitor_section4b.py's _install_fake):

    from testbench.fake_fleet_backend import install
    install(store_path, device_name="reference-laptop")
    # fleet_client.try_lease / apply_token_refill / etc. now all read/write
    # store_path instead of real Firebase, safely from multiple processes.
"""
import json
import os
import time
import random
from pathlib import Path

_LOCK_SUFFIX = ".lock"
_LOCK_TIMEOUT_S = 10.0
_LOCK_POLL_S = 0.01


class _FileLock:
    """Minimal cross-process, cross-platform lock via atomic file creation
    (O_CREAT|O_EXCL is atomic on POSIX and Windows alike). Not fair, not
    fancy — just correct for the small critical sections used here. Breaks
    a lock older than _LOCK_TIMEOUT_S so a killed process (test 7's whole
    point!) can never wedge every other process forever.
    """
    def __init__(self, path: Path):
        self.lock_path = Path(str(path) + _LOCK_SUFFIX)

    def __enter__(self):
        start = time.monotonic()
        while True:
            try:
                fd = os.open(str(self.lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                os.write(fd, str(os.getpid()).encode())
                os.close(fd)
                return self
            except FileExistsError:
                if time.monotonic() - start > _LOCK_TIMEOUT_S:
                    # Stale lock (owner died) — break it and retry once.
                    try:
                        os.remove(self.lock_path)
                    except OSError:
                        pass
                    start = time.monotonic()
                time.sleep(_LOCK_POLL_S * (1 + random.random()))

    def __exit__(self, *exc):
        try:
            os.remove(self.lock_path)
        except OSError:
            pass


class FileBackend:
    def __init__(self, store_path: Path):
        self.store_path = Path(store_path)
        if not self.store_path.exists():
            self.store_path.parent.mkdir(parents=True, exist_ok=True)
            self.store_path.write_text("{}")

    def _read(self) -> dict:
        try:
            return json.loads(self.store_path.read_text() or "{}")
        except (json.JSONDecodeError, FileNotFoundError):
            return {}

    def _write(self, data: dict) -> None:
        tmp = self.store_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data))
        os.replace(tmp, self.store_path)   # atomic on the same filesystem

    @staticmethod
    def _walk(root: dict, path: str, create: bool):
        node = root
        parts = [p for p in path.split("/") if p]
        for part in parts[:-1] if parts else []:
            if create:
                node = node.setdefault(part, {})
            else:
                node = node.get(part) if isinstance(node, dict) else None
                if node is None:
                    return None, None
        return node, (parts[-1] if parts else None)

    def get(self, path: str):
        root = self._read()
        parent, leaf = self._walk(root, path, create=False)
        if leaf is None:
            return root if not path else None
        if parent is None:
            return None
        return parent.get(leaf)

    def set(self, path: str, value) -> None:
        with _FileLock(self.store_path):
            root = self._read()
            parent, leaf = self._walk(root, path, create=True)
            parent[leaf] = value
            self._write(root)

    def update(self, path: str, data: dict) -> None:
        with _FileLock(self.store_path):
            root = self._read()
            parent, leaf = self._walk(root, path, create=True)
            cur = parent.get(leaf)
            if not isinstance(cur, dict):
                cur = {}
            cur.update(data)
            parent[leaf] = cur
            self._write(root)

    def transaction(self, path: str, fn):
        """Atomic read-modify-write across processes: the whole
        read -> fn(current) -> write happens while holding the file lock,
        which is what makes this a fair stand-in for Firebase's
        transaction() semantics for THIS bench's purposes (real races
        across real processes, single winner per attempt).
        """
        with _FileLock(self.store_path):
            root = self._read()
            parent, leaf = self._walk(root, path, create=True)
            current = parent.get(leaf)
            new_val = fn(current)
            parent[leaf] = new_val
            self._write(root)
            return new_val


def install(store_path, device_name: str, local_clock_offset_s: float = 0.0):
    """Monkeypatches sync_engine.fleet_client's private backend hooks to
    point at `store_path` instead of real Firebase. Same seam
    tests/test_throttle_monitor_section4b.py's _install_fake() uses.

    local_clock_offset_s: if non-zero, offsets THIS process's view of
    time.time() (not the shared server clock) — used by the bench's clock
    skew test to prove is_global_cooldown_active()/reclaim_stale_leases()
    genuinely never read local time, only the shared file's server clock.
    """
    import sync_engine.fleet_client as fleet_client
    import time as _time_module

    backend = FileBackend(store_path)

    # Capture the REAL (unpatched) time.time BEFORE any skew is applied
    # below, and have the fake "server clock" always read through this
    # captured reference — never through the module-global time.time,
    # which local_clock_offset_s is about to mutate process-wide. This is
    # what makes the fake actually equivalent to a real, independent
    # Firebase server clock: skewing THIS device's system clock must not
    # also skew the "server's" clock in the same process, or the whole
    # point of the test (server-timestamp discipline) is defeated by the
    # test harness itself rather than proven by it.
    _real_time = _time_module.time

    fleet_client._fb_get = lambda path: backend.get(path)
    fleet_client._fb_set = lambda path, v: backend.set(path, v)
    fleet_client._fb_update = lambda path, d: backend.update(path, d)
    fleet_client._fb_transaction = lambda path, fn: backend.transaction(path, fn)
    # Shared "server" clock: real wall time via the captured unpatched
    # reference, stored/read the same way by every process — matching
    # real Firebase's role as the one shared clock every device must defer
    # to instead of its own local clock.
    fleet_client._fb_server_now_ms = lambda probe_path="_meta/server_time_probe": _real_time() * 1000.0
    fleet_client._sv_timestamp = lambda: _real_time() * 1000.0
    fleet_client.get_device_name = lambda: device_name

    if local_clock_offset_s:
        # Skew ONLY this process's local wall clock, exactly like actually
        # setting a machine's system clock wrong — _get_server_now_ms()
        # must remain correct anyway, since it's derived from the shared
        # (unpatched-reference) server clock plus a skew estimate, not
        # from time.time() alone.
        _time_module.time = lambda: _real_time() + local_clock_offset_s

    return backend
