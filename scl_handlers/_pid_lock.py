"""
_pid_lock.py
============
Tiny helper shared by scl_handlers that launch the process, to close the
race window between "check if already running" and "write current_run.pid".

Uses an atomic exclusive-create lock file (works on Windows and POSIX)
so two near-simultaneous start commands can't both pass the "not running"
check and both launch a process.

Not a general-purpose library -- deliberately minimal, single purpose.
"""

import os
import time

LOCK_PATH = "current_run.pid.lock"
STALE_LOCK_SECONDS = 15  # a launch should never legitimately take this long


def acquire():
    """Return True if the lock was acquired, False if someone else
    already holds it (and it isn't stale)."""
    if os.path.exists(LOCK_PATH):
        age = time.time() - os.path.getmtime(LOCK_PATH)
        if age < STALE_LOCK_SECONDS:
            return False
        # stale lock from a crashed/interrupted launch -- clear it
        try:
            os.remove(LOCK_PATH)
        except OSError:
            pass
    try:
        fd = os.open(LOCK_PATH, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        os.close(fd)
        return True
    except FileExistsError:
        return False


def release():
    try:
        os.remove(LOCK_PATH)
    except OSError:
        pass
