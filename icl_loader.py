"""
icl_loader.py
=============
Instance-control (icl) command loader. Structural twin of initiator.py's
process_command(), but for the "gui_control" node instead of
"current_task", and dispatching to icl_handlers/ instead of scl_handlers/.

WHY THIS FILE HAS TO RUN INSIDE main.py's PROCESS:
thread_manager is a plain Python object created inside main.py. No
external process (like initiator.py) can call a method on an object
living in another process's memory -- that's an OS-level boundary, not
a design choice. This loader is the smallest possible piece of code
that has to live in-process to make instance-level remote control work.

WHAT IT IS NOT ALLOWED TO DO:
- import anything from sync_engine/
- import core.py's business-logic functions
- touch thread_manager's internals directly (only .start()/.stop()/.is_running())

Attached from gui.py with a single line:
    icl_loader.attach(thread_manager=tm.thread_manager, device_name=...)
"""

import threading
import time
from importlib import import_module

import debug_logger as log
from firebase_admin import db

from system_actions import ACTIONS

_active_handle = None

_last_processed_id = {}
_CMD_MAX_AGE_SECONDS = 60


def _process_instance_command(event, thread_manager):
    path = event.path  # e.g. "/" on first snapshot, or the changed subpath
    if event.data is None:
        return

    # event.data is the value at gui_control -- expect a dict when a
    # command has actually been written there.
    data = event.data if isinstance(event.data, dict) else None
    if not data or data.get("status") != "pending":
        return

    device_name = _active_handle["device_name"]
    ref = db.reference(f"/System_Commands/{device_name}/gui_control")

    cmd_id = data.get("cmd_id")
    issued_at = data.get("issued_at", 0)

    if cmd_id and _last_processed_id.get(device_name) == cmd_id:
        log.debug(f"[ICL:Loader] cmd_id={cmd_id} already processed for {device_name} - reconnect replay, ignoring")
        return

    if issued_at and (time.time() - issued_at) > _CMD_MAX_AGE_SECONDS:
        age = time.time() - issued_at
        log.warning(f"[ICL:Loader] ignoring stale pending command ({cmd_id}), age={age:.0f}s")
        ref.update({"status": "failed", "result_msg": "Stale command, ignored on reconnect."})
        return

    _last_processed_id[device_name] = cmd_id

    action = data.get("action")
    args = dict(data.get("args", {}) or {})
    # BUGFIX (v21): handlers that need to know "which device am I" (e.g.
    # start_server_instance falling back to a sane default the very first
    # time Layer 3 is started on a device that has never run locally) used
    # to have no way to get that without importing core/sync_engine, which
    # icl_handlers/* are explicitly forbidden from doing. This listener
    # already knows its own device_name (it's literally the path it's
    # listening on), so it's injected into args here -- pure data, no new
    # imports required on the handler side.
    args.setdefault("_device_name", device_name)

    if action not in ACTIONS or ACTIONS[action]["level"] != "icl":
        log.warning(f"[ICL:Loader] unrecognized or wrong-level action '{action}' — ignoring")
        ref.update({"status": "failed", "result_msg": "Unrecognized instance-level action."})
        return

    log.info(f"[ICL:Loader] dispatching action='{action}' args={args}")
    ref.update({"status": "in_progress"})

    try:
        handler = import_module(f"icl_handlers.{action}")
        result = handler.execute(args, thread_manager)
        ref.update({
            "status": result.get("status", "completed"),
            "result_msg": result.get("msg", ""),
        })
        log.info(f"[ICL:Loader] action='{action}' finished: {result}")
    except Exception as e:
        log.error(f"[ICL:Loader] action='{action}' raised: {e}", exc_info=True)
        ref.update({"status": "failed", "result_msg": str(e)})


def attach(thread_manager, device_name: str):
    """Call once from gui.py's __init__. Starts a background listener
    thread on /System_Commands/{device_name}/gui_control. Idle cost only
    -- this is a blocked-on-socket listener, not a polling loop, so it
    costs nothing while no command is pending."""
    global _active_handle
    if _active_handle is not None:
        log.debug("[ICL:Loader] attach() called again — already attached, ignoring")
        return

    _active_handle = {"device_name": device_name}
    path = f"/System_Commands/{device_name}/gui_control"

    def _callback(event):
        # Run the actual handler on its own thread so a slow instance
        # action (thread_manager.stop() can take a few seconds joining
        # threads) never blocks this listener from seeing further events.
        threading.Thread(
            target=_process_instance_command,
            args=(event, thread_manager),
            daemon=True,
        ).start()

    db.reference(path).listen(_callback)
    log.info(f"[ICL:Loader] attached, listening on {path}")


def detach():
    global _active_handle
    _active_handle = None
