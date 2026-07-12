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

COMMAND DELIVERY (no priority arbitration)
-------------------------------------------
There used to be a PRIORITY dict here (self > direct > select_all) used
by command_center.py to reject a new command via Firebase transaction
if an existing "pending" command on that node had equal-or-higher
priority. Removed by product decision: a command given to a device
should simply be carried out by whoever picks it up next, not silently
rejected because an earlier command never got picked up. See
command_center.send_command() -- every send now unconditionally
overwrites the target node, so the most recently sent command always
wins and a stuck "pending" entry (e.g. because Layer 2 wasn't running
yet to consume it) can never permanently block a resend.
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
