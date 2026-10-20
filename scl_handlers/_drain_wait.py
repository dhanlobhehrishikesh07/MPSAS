"""
scl_handlers/_drain_wait.py
───────────────────────────
Task 6D-2. How the SCL guard (initiator.py's process) waits for Layer 3 to
finish its drain before it terminates Layer 2. Replaces the blind 10 s / 15 s
waits that cut any drain longer than that.

The rule (the guard never invents its own number):
    fixed-seconds mode   wait  saved drain time + 15 s   (the engine enforces
                         the deadline itself; the 15 s covers the hard stage,
                         closing the pools and saving the pending list)
    until-done mode      wait while the engine keeps reporting; give up after
                         the 10-minute cap, or sooner if its status file stops
                         being updated for 30 s (a wedged engine)
    nobody answers       if nothing consumes the command within 10 s, Layer 2
                         is down: carry on at once, as before

At the limit the guard never cuts silently and never cuts first: it writes
force_stop.flag (the engine goes to its hard stage), waits 20 s more, and only
then returns "cut"; the caller terminates Layer 2 and the message says how
many files were left. Those files are recovered at the next start (pending
list or the catch-up scan).

Layer 1 does not import sync_engine (it stays thin), so the two local files and
the settings are read here with tiny readers. tests/test_scl_drain_wait.py
checks them against sync_engine's own readers so they cannot drift apart.
"""
import json
import os
import time
from pathlib import Path

import debug_logger as log

FOLDER = Path(__file__).resolve().parent.parent
STATUS_PATH = FOLDER / "stop_status.json"
FORCE_FLAG_PATH = FOLDER / "force_stop.flag"
SETTINGS_PATH = FOLDER / "engine_settings.json"

GRACE_AFTER_DEADLINE_S = 15.0     # added to the saved drain time
FORCE_WAIT_S = 20.0               # after the flag, before the cut
UNTIL_DONE_CAP_S = 600.0          # 10 minutes
NO_LISTENER_S = 10.0              # nobody consumed the command
STALE_STATUS_S = 30.0             # until-done: status file not updated this long
POLL_S = 0.5
DEFAULT_DEADLINE_S = 30.0

_TERMINAL = {"success", "completed", "failed"}


def read_drain_setting(path=None):
    """(mode, deadline_s): ("seconds", 30.0) or ("until_done", None). Same
    rules as sync_engine.engine_settings.load(): missing, unreadable or
    invalid values fall back to the defaults."""
    mode, deadline = "seconds", DEFAULT_DEADLINE_S
    try:
        raw = json.loads(Path(path or SETTINGS_PATH).read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            if raw.get("drain_mode") in ("seconds", "until_done"):
                mode = raw["drain_mode"]
            v = raw.get("drain_deadline_s")
            if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                deadline = float(v)
    except Exception:
        pass
    return (mode, None) if mode == "until_done" else (mode, deadline)


def wait_limit_s(setting=None) -> float:
    """How long the guard waits before it starts the force step."""
    mode, deadline = setting or read_drain_setting()
    return UNTIL_DONE_CAP_S if mode == "until_done" else deadline + GRACE_AFTER_DEADLINE_S


def read_status(path=None):
    try:
        return json.loads(Path(path or STATUS_PATH).read_text(encoding="utf-8"))
    except Exception:
        return None


def write_force_flag(path=None) -> bool:
    try:
        Path(path or FORCE_FLAG_PATH).write_text(f"{time.time():.3f}", encoding="utf-8")
        return True
    except Exception:
        return False


def _node(poller, ref):
    try:
        data = poller(ref)
    except Exception as e:
        log.error(f"[SCL:DrainWait] read failed: {e}", exc_info=True)
        return {}
    return data if isinstance(data, dict) else {}


def stop_layer3(device_name, *, sender=None, poller=None, status_reader=None,
                flag_writer=None, setting=None, clock=time.monotonic, wall=time.time,
                sleep=time.sleep) -> dict:
    """Ask Layer 3 to stop (the shutdown_server_instance command) and wait for
    its drain as described at the top of this file.

    Returns {"outcome", "status", "cut", "files_left", "elapsed_s", "summary"}.
    outcome: stopped | failed | no_listener | forced | cut.
    status ("success" / "failed" / "timeout" / "cut") is what the cascade
    handlers print. The caller terminates Layer 2 afterwards in every case;
    this function only decides how long to wait and says what happened.
    All collaborators can be injected (tests do); the defaults are the real
    Firebase bridge and the real local files."""
    if sender is None or poller is None:
        from scl_handlers import _icl_bridge
        sender = sender or (lambda: _icl_bridge.send_icl(device_name, "shutdown_server_instance"))
        poller = poller or (lambda ref: ref.get())
    status_reader = status_reader or read_status
    flag_writer = flag_writer or write_force_flag
    mode, deadline = setting or read_drain_setting()
    limit = UNTIL_DONE_CAP_S if mode == "until_done" else deadline + GRACE_AFTER_DEADLINE_S

    ref = sender()
    t0, wall0 = clock(), wall()
    log.info(f"[SCL:DrainWait] Layer 3 stop sent; mode={mode} drain={deadline} "
             f"-> will wait up to {limit:.0f}s before the force step")
    consumed = False
    forced_at = None

    def finish(outcome, status, cut, node=None, files_left=None):
        elapsed = round(clock() - t0, 1)
        if outcome == "stopped":
            summary = f"stopped in {elapsed:.0f}s"
            if node and node.get("result_msg"):
                summary += f" ({node['result_msg']})"
        elif outcome == "forced":
            summary = f"stopped after Force stop at {elapsed:.0f}s (drain was cut short; unfinished files are saved for the next start)"
        elif outcome == "failed":
            summary = f"failed ({(node or {}).get('result_msg', 'no message')})"
        elif outcome == "no_listener":
            summary = "not answering (Layer 2 is probably already down)"
        else:
            left = "unknown" if files_left is None else files_left
            summary = (f"CUT at the limit after {elapsed:.0f}s with {left} file(s) left; "
                       f"they are recovered at the next start (pending list or catch-up scan)")
        (log.warning if outcome in ("cut", "forced", "failed") else log.info)(f"[SCL:DrainWait] Layer 3: {summary}")
        return {"outcome": outcome, "status": status, "cut": outcome == "cut",
                "files_left": files_left, "elapsed_s": elapsed, "summary": summary}

    while True:
        node = _node(poller, ref)
        st = node.get("status")
        if st in _TERMINAL:
            ok = st in ("success", "completed")
            if ok and forced_at is not None:
                return finish("forced", "success", False, node)
            return finish("stopped" if ok else "failed", "success" if ok else "failed", False, node)
        if st == "in_progress":
            consumed = True
        elapsed = clock() - t0

        if forced_at is None:
            if not consumed and elapsed >= NO_LISTENER_S:
                return finish("no_listener", "timeout", False)
            snap = status_reader() or {}
            stale = (mode == "until_done" and consumed and snap.get("updated_at")
                     and snap.get("updated_at") >= wall0 - 1
                     and wall() - snap["updated_at"] > STALE_STATUS_S)
            if consumed and (elapsed >= limit or stale):
                log.warning(f"[SCL:DrainWait] limit reached ({'status file stale' if stale else f'{limit:.0f}s'}): "
                            f"writing force_stop.flag")
                flag_writer()
                forced_at = clock()
        elif clock() - forced_at >= FORCE_WAIT_S:
            snap = status_reader() or {}
            return finish("cut", "cut", True, node, snap.get("files_left"))
        sleep(POLL_S)
