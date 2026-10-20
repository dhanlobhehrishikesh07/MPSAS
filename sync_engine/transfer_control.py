"""
sync_engine.transfer_control
────────────────────────────
Two tiny shared signals for a safe stop (task 6A). No imports from the rest
of the engine, so any module may use them.

ABORT
    Set at the hard stage of a drain (deadline reached, stall guard hit, or
    Force stop). Queued chunk tasks check it and return a failure at once
    instead of starting a network call, so the file task that is waiting for
    them is released and can stop cleanly. A call that is already in flight
    is NOT interrupted. Cleared again when the pools are reopened.

progress clock
    note_progress() is called whenever a chunk or file finishes.
    seconds_since_progress() is what the drain's stall guard reads: "no
    bytes have moved for N seconds". A plain assignment, no lock, so it
    adds nothing measurable to the transfer path.
"""
import threading
import time

ABORT = threading.Event()
_progress = [time.monotonic()]


def note_progress() -> None:
    _progress[0] = time.monotonic()


def seconds_since_progress() -> float:
    return time.monotonic() - _progress[0]


def reset() -> None:
    """Start of an engine run: nothing aborted, progress clock restarted."""
    ABORT.clear()
    note_progress()
