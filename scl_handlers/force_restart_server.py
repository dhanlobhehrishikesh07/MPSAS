import os
import time

import psutil

import debug_logger as log
from scl_handlers import _drain_wait, shutdown_server, start_server


def _layer2_is_up():
    """Local check, mirrors initiator.py's _check_layer2_gui_running():
    is main.py's GUI process actually alive right now, per
    current_run.pid?"""
    if not os.path.exists("current_run.pid"):
        return False
    try:
        with open("current_run.pid", "r") as f:
            pid = int(f.read().strip())
        return psutil.pid_exists(pid)
    except Exception:
        return False


def execute(args, device_name):
    """The vice-versa cascade:

    - Currently ON  -> tear down back-to-front (Layer 3 via a graceful
      icl stop, then Layer 2 via process termination), THEN relaunch
      front-to-back (Layer 2 + Layer 3 together, via the same
      --auto-start path force_startup.py / start_server.py use).
    - Currently OFF -> nothing to tear down; the vice-versa of that is
      simply doing the relaunch half on its own.

    Either path always ends with both layers up -- that's the one
    guarantee force_restart makes regardless of starting state. Layer 1
    (this very process, initiator.py) is never touched: it has to stay
    alive throughout to actually perform the restart. (If a true restart
    of the initiator OS process itself is ever wanted, that is a
    separate, currently-unbuilt action -- flagged here rather than
    silently folded into this one, since Layer 1 killing itself mid-cascade
    would strand Layers 2/3 restart with nothing left to run it, and Layer 1
    can never bring itself back up remotely per system_actions.py.)
    """
    log.debug(f"[SCL:ForceRestartServer] execute() called for device={device_name} args={args}")
    was_up = _layer2_is_up()
    steps = []

    if was_up:
        log.info("[SCL:ForceRestartServer] currently ON — graceful Layer 3 stop, then Layer 2 stop")
        # Task 6D-2: same drain wait as force_shutdown (no blind 10 s)
        drain = _drain_wait.stop_layer3(device_name)
        steps.append(f"Layer 3 stop: {drain['summary']}")

        l2_down = shutdown_server.execute(args, device_name)
        steps.append(f"Layer 2 stop: {l2_down.get('status')}")
        time.sleep(1.0)  # give the OS a moment to release the port/files
    else:
        log.info("[SCL:ForceRestartServer] currently OFF — no teardown needed, starting fresh")

    log.info("[SCL:ForceRestartServer] launching main.py --auto-start (Layer 2 + Layer 3 together)")
    result = start_server.execute(args, device_name)
    steps.append(f"Relaunch: {result.get('status')}")

    ok = result.get("status") == "success"
    log.info(f"[SCL:ForceRestartServer] cascade complete: {steps}")
    return {
        "status": "success" if ok else "failed",
        "msg": "Force restart complete — " + "; ".join(steps),
    }
