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

import time
import uuid

from firebase_admin import db

import debug_logger as log
from system_actions import ACTIONS, path_of


def send_command(action: str, targets, my_device_name: str, args=None, issued_by=None):
    """
    Send a system-management command to one or more devices.

    action          -- must be a key in system_actions.ACTIONS
    targets         -- list of device names to send to (can be [self],
                        [other_device], or the full registered list for
                        "select all")
    my_device_name  -- kept in the signature for call-site compatibility
                        (no longer used for priority classification --
                        see note below)
    args            -- optional dict passed through to the handler
    issued_by       -- optional identity string for the audit trail
                        (defense-in-depth alongside Firebase Security
                        Rules -- see MODULARIZATION notes)

    Delivery model: unconditional overwrite, no priority arbitration.
    There used to be a self/direct/select_all priority race here (a
    Firebase transaction that rejected a new command if an existing
    "pending" command had equal-or-higher priority). That caused a real
    bug: if a command was sent while nothing was running to consume it
    (e.g. Layer 2 not up yet), it sat "pending" forever and silently
    blocked every later resend to that same node -- exactly the
    "was not sent... a higher-priority command already had that node"
    dialog. Removed by product decision: whoever is given a command
    should simply operate on it. Every send here just calls .set(),
    so the most recently issued command for a device is always the one
    that gets acted on next, and nothing can get permanently stuck.

    Returns a dict of {device_name: bool} -- True unless the write
    itself raised (e.g. lost Firebase connectivity), never False for
    priority reasons anymore.
    """
    if action not in ACTIONS:
        raise KeyError(f"Unknown action '{action}' -- check system_actions.ACTIONS")

    leaf = path_of(action)
    payload_args = dict(args or {})
    if issued_by:
        payload_args["_issued_by"] = issued_by

    results = {}
    for device in targets:
        path = f"/System_Commands/{device}/{leaf}"
        ref = db.reference(path)
        try:
            ref.set({
                "action": action,
                "args": payload_args,
                "status": "pending",
                "cmd_id": str(uuid.uuid4()),
                "issued_at": time.time(),
            })
            results[device] = True
            log.info(f"[CommandCenter] sent '{action}' to '{device}'")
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


def telemetry_snapshot():
    """Read-only fetch of the ENTIRE /System_Telemetry tree in one call:
    {device_name: {telemetry_dict}}.

    This is the Command Centre's device source of truth -- deliberately
    NOT registered_devices()/online_devices() above, because those only
    ever get written by sync_engine/infra_stream.py, i.e. only once
    Layer 3 (the core sync engine) has actually started. A device
    running only Layer 1 (initiator.py) would be invisible to the
    Command Centre forever under that model, even though initiator.py
    writes its own telemetry heartbeat the instant it boots. Sourcing
    from /System_Telemetry instead means a server appears here the
    moment its initiator starts, independent of whether Layer 2 (GUI)
    or Layer 3 (core sync) have come up yet.

    Each telemetry dict is expected to carry (see initiator.py):
      layer1_initiator_active, layer2_gui_running,
      layer3_core_sync_running, last_ping_timestamp, plus the existing
      cpu/ram/disk fields.
    """
    try:
        return db.reference("/System_Telemetry").get() or {}
    except Exception as e:
        log.error(f"[CommandCenter] failed to read telemetry snapshot: {e}", exc_info=True)
        return {}
