"""
sync_engine.stop_status
───────────────────────
The status board of a stop (task 6D-1). One place that says how the closing
is going, so every door (GUI, ICL, SCL) reads the same answer.

Board (a plain dict, read with snapshot()):
    stop_id      unique id of this stop (changes every stop; lets a reader
                 tell a new stop from the leftover of an old one)
    state        STOPPED, STARTING, RUNNING or DRAINING (engine state)
    phase        idle, intake_closed, draining, hard_stage, closing_pools,
                 saving, monitor_stop, done
    files_left   top-level files still running or queued
    elapsed_s    seconds since the stop began
    deadline_s   the drain time in use (None = until done)
    idle_s       seconds since any byte moved (the stall-guard clock)
    result       "" while closing; then clean / deadline / stall / forced /
                 already_stopped / error
    updated_at   wall-clock time of the last update (time.time())

Two local files next to the code (same folder for the engine and for the
initiator, because both change into it at start), never synced:
    stop_status.json   the board, written atomically at every phase change
                       and about once a second while draining. The SCL guard
                       reads it to see that a long drain is still moving.
    force_stop.flag    created by the SCL guard when its patience runs out.
                       The drain loop looks for it and goes to the hard stage.
                       A file, not a Firebase command, because the single
                       gui_control slot is busy carrying the stop itself.

Both paths can be changed (tests do this). Nothing here imports the rest of
the engine except transfer_control (a two-signal module).
"""
import json
import os
import threading
import time
from pathlib import Path

from sync_engine import transfer_control

_HERE = Path(__file__).resolve().parent.parent
STATUS_PATH = _HERE / "stop_status.json"
FORCE_FLAG_PATH = _HERE / "force_stop.flag"

WRITE_INTERVAL_S = 1.0

_lock = threading.Lock()
_board = {
    "stop_id": "", "state": "STOPPED", "phase": "idle", "files_left": 0,
    "elapsed_s": 0.0, "deadline_s": None, "idle_s": 0.0, "result": "",
    "updated_at": 0.0,
}
_t0 = [None]
_last_write = [0.0]


def snapshot() -> dict:
    """A copy of the board with the live clocks filled in."""
    with _lock:
        b = dict(_board)
        t0 = _t0[0]
    if t0 is not None and b["phase"] not in ("idle", "done"):
        b["elapsed_s"] = round(time.monotonic() - t0, 1)
    b["idle_s"] = round(transfer_control.seconds_since_progress(), 1)
    return b


def begin(state: str, deadline_s) -> str:
    """A stop begins. Returns the new stop_id. Also clears a leftover force
    flag from an earlier stop and writes the first snapshot at once."""
    clear_force_flag()
    stop_id = f"{time.time():.3f}"
    with _lock:
        _t0[0] = time.monotonic()
        _board.update(stop_id=stop_id, state=state, phase="intake_closed",
                      files_left=0, elapsed_s=0.0, deadline_s=deadline_s,
                      result="", updated_at=time.time())
    write_file(force=True)
    return stop_id


def update(write: bool = True, **fields) -> None:
    """Change board fields. Writes the file at once (a phase change) or at
    most once per WRITE_INTERVAL_S (write=False is the throttled path)."""
    with _lock:
        _board.update(fields)
        _board["updated_at"] = time.time()
    write_file(force=write)


def finish(state: str, result: str, files_left: int = 0) -> None:
    update(state=state, phase="done", result=result, files_left=files_left)


def write_file(force: bool = False) -> bool:
    """Atomic write of the board (temp file, then rename). Throttled to once
    per WRITE_INTERVAL_S unless force. Never raises: a status file that
    cannot be written must not stop a stop."""
    now = time.monotonic()
    if not force and now - _last_write[0] < WRITE_INTERVAL_S:
        return False
    _last_write[0] = now
    try:
        data = snapshot()
        tmp = STATUS_PATH.with_name(STATUS_PATH.name + ".tmp")
        tmp.write_text(json.dumps(data), encoding="utf-8")
        os.replace(tmp, STATUS_PATH)
        return True
    except Exception:
        return False


def read_file(path=None):
    """What a different process (the SCL guard) sees. None if the file is
    missing or unreadable."""
    try:
        return json.loads(Path(path or STATUS_PATH).read_text(encoding="utf-8"))
    except Exception:
        return None


def request_force_flag() -> bool:
    """Used by the SCL guard: ask the engine to go to the hard stage now."""
    try:
        FORCE_FLAG_PATH.write_text(f"{time.time():.3f}", encoding="utf-8")
        return True
    except Exception:
        return False


def force_flag_present() -> bool:
    return FORCE_FLAG_PATH.exists()


def clear_force_flag() -> None:
    try:
        FORCE_FLAG_PATH.unlink()
    except FileNotFoundError:
        pass
    except Exception:
        pass
