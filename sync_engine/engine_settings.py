"""
sync_engine.engine_settings
───────────────────────────
Local, per-machine engine settings (task 6A). Not synced anywhere.

File: engine_settings.json next to the code (SETTINGS_PATH). Keys:

    drain_mode        "seconds" (default) or "until_done"
    drain_deadline_s  seconds to let running files finish at Stop (default 30)
    stall_guard_s     in either mode, if no bytes moved for this long the
                      drain moves to the hard stage (default 120; 0 = off)
    catch_up_scan     start-up scan for files never uploaded (task 6C):
                      "since_last_run" (default), "all", or "off"

A missing, unreadable or invalid file falls back to the defaults with a
warning; the engine must always be able to stop.
"""
import json
import os
from pathlib import Path

import debug_logger as log

SETTINGS_PATH = Path(__file__).resolve().parent.parent / "engine_settings.json"
DEFAULTS = {"drain_mode": "seconds", "drain_deadline_s": 30, "stall_guard_s": 120,
            "catch_up_scan": "since_last_run"}
_UNSET = object()


def _positive(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0


def load() -> dict:
    s = dict(DEFAULTS)
    try:
        if SETTINGS_PATH.exists():
            raw = json.loads(SETTINGS_PATH.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                if raw.get("drain_mode") in ("seconds", "until_done"):
                    s["drain_mode"] = raw["drain_mode"]
                if raw.get("catch_up_scan") in ("since_last_run", "all", "off"):
                    s["catch_up_scan"] = raw["catch_up_scan"]
                if _positive(raw.get("drain_deadline_s")):
                    s["drain_deadline_s"] = raw["drain_deadline_s"]
                g = raw.get("stall_guard_s")
                if isinstance(g, (int, float)) and not isinstance(g, bool) and g >= 0:
                    s["stall_guard_s"] = g
            else:
                log.warning(f"[EngineSettings] {SETTINGS_PATH.name} is not an object; using defaults")
    except Exception as e:
        log.warning(f"[EngineSettings] could not read {SETTINGS_PATH}: {e}; using defaults")
    return s


def save(settings: dict) -> None:
    """Atomic write (temp file, then rename)."""
    data = dict(DEFAULTS)
    data.update({k: settings[k] for k in DEFAULTS if k in settings})
    tmp = SETTINGS_PATH.with_name(SETTINGS_PATH.name + ".tmp")
    tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
    os.replace(tmp, SETTINGS_PATH)


def resolve_catch_up() -> str:
    """The catch-up scan mode: since_last_run (default), all, or off."""
    return load()["catch_up_scan"]


def resolve_drain(drain_deadline_s=_UNSET, stall_guard_s=_UNSET):
    """Return (deadline_s, stall_guard_s) for a stop. deadline_s None means
    wait until done. Explicit arguments win over the file; passing
    drain_deadline_s=None asks for wait-until-done; stall_guard_s 0 or None
    turns the guard off (returned as None)."""
    s = load()
    if drain_deadline_s is _UNSET:
        deadline = None if s["drain_mode"] == "until_done" else float(s["drain_deadline_s"])
    else:
        deadline = None if drain_deadline_s is None else float(drain_deadline_s)
    stall = s["stall_guard_s"] if stall_guard_s is _UNSET else stall_guard_s
    stall = float(stall) if stall else None
    return deadline, stall
