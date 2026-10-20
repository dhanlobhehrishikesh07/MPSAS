"""
_icl_bridge.py
==============
Tiny helper for scl-level handlers (force_shutdown, force_restart_server)
that need to trigger a Layer-3 (icl-level) action from inside
initiator.py's own process.

scl_handlers run inside initiator.py's OS process; thread_manager only
ever exists as a live Python object inside main.py's process. There is
no shortcut across that boundary -- the only channel is the same
/System_Commands/.../gui_control Firebase protocol icl_loader.py (living
inside main.py) already listens on. See system_actions.py's LEVELS note.

Not a general-purpose library -- deliberately minimal, single purpose,
mirrors the naming/behavior of command_center.send_command() so a
Command-Centre-issued icl command and an scl-orchestrated one look
identical to icl_loader.py.
"""

import time

from firebase_admin import db

import debug_logger as log
from system_actions import ACTIONS

_TERMINAL_STATUSES = {"success", "completed", "failed"}


def send_icl(device_name, action, args=None):
    """Task 6D-2: write an icl-level command to this device's gui_control
    node and return the reference, without waiting. The SCL drain wait
    (_drain_wait.py) polls the node itself so it can tell "nobody is
    listening" from "the engine is draining". send_icl_and_wait below is
    unchanged in behavior."""
    if action not in ACTIONS or ACTIONS[action]["level"] != "icl":
        raise ValueError(f"'{action}' is not a registered icl-level action")
    ref = db.reference(f"/System_Commands/{device_name}/gui_control")
    ref.set({"action": action, "args": dict(args or {}), "status": "pending"})
    return ref


def send_icl_and_wait(device_name, action, args=None, timeout=15, poll_interval=0.5):
    """Writes an icl-level command to this device's own gui_control node
    and polls for icl_loader.py to flip it to a terminal status.

    Polling (not a Firebase .listen() callback) is deliberate: this runs
    on a plain background thread spawned by initiator.py's
    _run_scl_handler, not inside an event loop.

    Returns the final node dict on success/failure, or a synthetic
    {"status": "timeout", ...} dict if nothing consumed it in time --
    which is a normal, expected outcome whenever Layer 2 isn't actually
    up to run icl_loader.py in the first place (e.g. Layer 3 was already
    off because Layer 2 was already off).
    """
    ref = send_icl(device_name, action, args)
    log.info(f"[SCL:ICLBridge] sent icl '{action}' to self, waiting up to {timeout}s")

    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            data = ref.get()
        except Exception as e:
            log.error(f"[SCL:ICLBridge] read failed while waiting on '{action}': {e}", exc_info=True)
            data = None
        if isinstance(data, dict) and data.get("status") in _TERMINAL_STATUSES:
            log.info(f"[SCL:ICLBridge] icl '{action}' finished: {data}")
            return data
        time.sleep(poll_interval)

    log.warning(f"[SCL:ICLBridge] icl '{action}' timed out after {timeout}s "
                f"(Layer 2 likely not running to consume it)")
    return {"status": "timeout", "result_msg": "No response from Layer 2/3 (may already be down)."}
