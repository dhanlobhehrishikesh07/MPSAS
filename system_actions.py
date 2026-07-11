"""
system_actions.py
==================
Single source of truth for the system-management command layer.

This file is PURE DATA. It contains no logic that touches sync_engine,
core, threads, or gui internals. It is imported by:
    - gui.py            (writer: builds and sends commands)
    - initiator.py       (scl reader/dispatcher, process-level)
    - icl_loader.py       (icl reader/dispatcher, instance-level)
    - scl_handlers/*.py   (reference ACTIONS for validation, optional)
    - icl_handlers/*.py   (reference ACTIONS for validation, optional)

Adding a new remote action means adding ONE line here, plus dropping a
new handler file in scl_handlers/ or icl_handlers/. Nothing else needs
to change.

LEVELS
------
"scl" = process-control layer. Handlers live in scl_handlers/, are
        dispatched by initiator.py, and only ever touch the OS process
        (launch / terminate / relaunch by PID). They run in a completely
        separate OS process from main.py.

"icl" = instance-control layer. Handlers live in icl_handlers/, are
        dispatched by icl_loader.py, and only ever call the two public
        methods thread_manager already exposes: .start() / .stop().
        This code runs INSIDE main.py's process (it has to -- that's
        where thread_manager's Python object actually lives) but it
        never imports anything from sync_engine/.

PRIORITY
--------
Used only to resolve same-instant collisions on a single device's
command node via a Firebase transaction (see gui.py: send_command()).
Higher number wins. This does NOT affect normal sequential commands --
those are already serialized correctly by the existing
status == "pending" guard in process_command()/process_instance_command().
"""

ACTIONS = {
    # ---- process-level (scl) ------------------------------------------
    "start_server_room": {
        "level": "scl",
        "path": "current_task",
        "label": "Start (room only)",
        "destructive": False,
    },
    "start_server_room_instantiate": {
        "level": "scl",
        "path": "current_task",
        "label": "Start + instantiate",
        "destructive": False,
    },
    "force_shutdown": {
        "level": "scl",
        "path": "current_task",
        "label": "Force shutdown",
        "destructive": True,
    },
    "force_restart_server": {
        "level": "scl",
        "path": "current_task",
        "label": "Force restart",
        "destructive": True,
    },

    # ---- instance-level (icl) ------------------------------------------
    "shutdown_server_instance": {
        "level": "icl",
        "path": "gui_control",
        "label": "Stop instance",
        "destructive": False,
    },
    "restart_server_instance": {
        "level": "icl",
        "path": "gui_control",
        "label": "Restart instance",
        "destructive": False,
    },
}

# Sender-type -> priority. Used by send_command()'s Firebase transaction
# to decide which of several same-instant commands to a single device
# should win the node. self > direct > select_all, as discussed.
PRIORITY = {
    "self": 3,
    "direct": 2,
    "select_all": 1,
}


def level_of(action: str) -> str:
    """Return 'scl' or 'icl' for a given action name. Raises KeyError
    for unknown actions -- callers should let that surface, not swallow
    it, since a typo'd action name should fail loudly at send time."""
    return ACTIONS[action]["level"]


def path_of(action: str) -> str:
    """Return the Firebase leaf name ('current_task' or 'gui_control')
    a given action should be written to under
    /System_Commands/{device_name}/{path}."""
    return ACTIONS[action]["path"]


def is_destructive(action: str) -> bool:
    return ACTIONS[action].get("destructive", False)


def sender_type(targets, my_device_name: str) -> str:
    """Classify a send_command() call as 'self', 'direct', or
    'select_all' purely from its target list -- this is the ONE place
    that decision gets made, so every caller (buttons, checkbox
    fan-out, self-command) gets consistent behavior for free."""
    if list(targets) == [my_device_name]:
        return "self"
    if len(targets) == 1:
        return "direct"
    return "select_all"
