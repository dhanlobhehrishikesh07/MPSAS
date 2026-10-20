"""
sync_engine.run_state
─────────────────────
The engine's run marker (task 6C): one small local file that answers two
questions at every start.

  1. Did the last run stop cleanly?  (running == True at start means it did
     not: a crash, a kill, a power cut. The engine then runs in recovery mode.)
  2. Since when could a file have been created without being uploaded?
     (scan_watermark: the catch-up scan only looks at files changed since it.)

File: engine_run_state.json next to the code (RUN_STATE_PATH), local, never
synced, written as temp file + fsync + os.replace.

    {"format": 1, "running": bool, "started_at": ts, "stopped_at": ts,
     "scan_watermark": ts, "pid": int, "server_name": str}

begin_run()  at start: reads the previous state, writes running = True.
end_run()    at the very end of a clean stop: running = False; the watermark
             moves up to this run's start ONLY if every scan finished, so a
             crashed or interrupted scan is simply repeated from the old
             watermark at the next start (safe: the scan is idempotent).

A missing file is a first run (nothing to scan: files that were there before
the engine ever ran are not "created while offline"). An unreadable file is
moved aside (.bad), treated as an unclean stop, and there is no watermark.
"""
import json
import os
import time
from pathlib import Path

import debug_logger as log

FORMAT_VERSION = 1
RUN_STATE_PATH = Path(__file__).resolve().parent.parent / "engine_run_state.json"


def _read():
    """(state dict or None, status 'none' | 'ok' | 'bad')."""
    p = Path(RUN_STATE_PATH)
    if not p.exists():
        return None, "none"
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(raw, dict) or not isinstance(raw.get("running"), bool):
            raise ValueError("not a run-state file")
        if not isinstance(raw.get("format"), int) or raw["format"] > FORMAT_VERSION:
            raise ValueError(f"unsupported format {raw.get('format')!r}")
        return raw, "ok"
    except Exception as e:
        log.warning(f"[RunState] {p.name} is unreadable ({e}); moved aside as .bad")
        try:
            os.replace(p, p.with_name(p.name + ".bad"))
        except Exception as e2:
            log.error(f"[RunState] could not move {p.name} aside: {e2}")
        return None, "bad"


def _write(state: dict) -> None:
    p = Path(RUN_STATE_PATH)
    tmp = p.with_name(p.name + ".tmp")
    state = dict(state, format=FORMAT_VERSION)
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, p)


def current() -> dict:
    """The state on disk right now ({} if none or unreadable)."""
    st, _ = _read()
    return st or {}


def begin_run(server_name: str = "") -> dict:
    """Call once at engine start. Returns:
        unclean     True if the previous run did not stop cleanly
        first_run   True if there was no previous state at all
        scan_since  timestamp the catch-up scan should look back to, or None
        started_at  this run's start time"""
    prev, status = _read()
    now = time.time()
    unclean = status == "bad" or bool(prev and prev.get("running"))
    wm = prev.get("scan_watermark") if prev else None
    if not isinstance(wm, (int, float)):
        wm = None
    info = {"unclean": unclean, "first_run": status == "none", "scan_since": wm, "started_at": now}
    if unclean:
        log.warning(f"[RunState] the previous run did NOT stop cleanly (state={status}); "
                    f"starting in recovery mode")
    try:
        _write({"running": True, "started_at": now,
                "scan_watermark": wm if wm is not None else now,
                "pid": os.getpid(), "server_name": server_name})
    except Exception as e:
        log.error(f"[RunState] could not write {Path(RUN_STATE_PATH).name}: {e}", exc_info=True)
    return info


def end_run(scans_complete: bool = True) -> None:
    """Call at the very end of a clean stop."""
    st, _ = _read()
    if not st or not st.get("running"):
        log.debug("[RunState] end_run: no running marker to clear")
        return
    now = time.time()
    st["running"] = False
    st["stopped_at"] = now
    if scans_complete:
        st["scan_watermark"] = st.get("started_at", now)
    else:
        log.warning("[RunState] a catch-up scan did not finish; the watermark stays where it was "
                    "so the next start repeats it")
    _write(st)
