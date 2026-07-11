"""
command_center.py
==================
The single writer entry point for the system-management command layer.
Every button, every checkbox fan-out send, every self-command in the
GUI goes through send_command() below -- so there is exactly one place
that decides which Firebase node an action targets and how same-instant
collisions on one device get resolved.

This module only ever writes to /System_Commands/... paths. It never
imports sync_engine, and it never calls thread_manager directly (that
happens inside icl_handlers/, dispatched by icl_loader.py -- this file
only ever talks to Firebase).
"""

from firebase_admin import db

import debug_logger as log
from system_actions import ACTIONS, PRIORITY, level_of, path_of, sender_type


def _resolve_transaction(current, action, priority, args):
    """Transaction function: only let this write proceed if nothing is
    pending, or the pending command has a LOWER priority than ours.
    Runs atomically -- Firebase retries this automatically on conflict,
    so there's no read-then-write race even with multiple writers."""
    if current and current.get("status") == "pending":
        existing_priority = current.get("priority", 0)
        if existing_priority >= priority:
            # Someone equal-or-higher priority already claimed this slot
            # this instant -- don't clobber it. Returning None aborts
            # the transaction (no write happens).
            return None
    return {
        "action": action,
        "args": args or {},
        "status": "pending",
        "priority": priority,
    }


def send_command(action: str, targets, my_device_name: str, args=None, issued_by=None):
    """
    Send a system-management command to one or more devices.

    action          -- must be a key in system_actions.ACTIONS
    targets         -- list of device names to send to (can be [self],
                        [other_device], or the full registered list for
                        "select all")
    my_device_name  -- this GUI instance's own device name, used to
                        classify the send as self/direct/select_all
    args            -- optional dict passed through to the handler
    issued_by       -- optional identity string for the audit trail
                        (defense-in-depth alongside Firebase Security
                        Rules -- see MODULARIZATION notes)

    Returns a dict of {device_name: bool} indicating whether the write
    was accepted for each target (False = lost the priority race).
    """
    if action not in ACTIONS:
        raise KeyError(f"Unknown action '{action}' -- check system_actions.ACTIONS")

    stype = sender_type(targets, my_device_name)
    priority = PRIORITY[stype]
    leaf = path_of(action)
    payload_args = dict(args or {})
    if issued_by:
        payload_args["_issued_by"] = issued_by

    results = {}
    for device in targets:
        path = f"/System_Commands/{device}/{leaf}"
        ref = db.reference(path)
        try:
            outcome = ref.transaction(
                lambda cur: _resolve_transaction(cur, action, priority, payload_args)
            )
            accepted = outcome is not None
            results[device] = accepted
            if accepted:
                log.info(f"[CommandCenter] sent '{action}' to '{device}' (priority={stype})")
            else:
                log.warning(f"[CommandCenter] '{action}' to '{device}' lost priority race — not sent")
        except Exception as e:
            log.error(f"[CommandCenter] failed sending '{action}' to '{device}': {e}", exc_info=True)
            results[device] = False

    return results


def registered_devices():
    """Read-only fetch of the known device list, straight from the raw
    firebase_admin SDK -- NOT via sync_engine's wrapped functions, so
    this stays fully independent of sync_engine's internal API."""
    try:
        data = db.reference("Registered_Server_Locations").get() or {}
        return sorted(data.keys())
    except Exception as e:
        log.error(f"[CommandCenter] failed to read registered devices: {e}", exc_info=True)
        return []


def online_devices():
    try:
        data = db.reference("Online_Servers_Activated").get() or {}
        return set(data.keys())
    except Exception as e:
        log.error(f"[CommandCenter] failed to read online devices: {e}", exc_info=True)
        return set()
