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
    # Layer 1 (initiator.py) can NEVER be started remotely -- it's the
    # first remote listener, so nothing would be alive to receive a
    # "start layer 1" command. That's why there is no start_layer1 /
    # "start initiator" action anywhere in this table. It CAN be told
    # to stop remotely (shutdown_layer1, below) -- that's a one-way door;
    # whoever needs it back has to physically/manually run initiator.py
    # again.
    #
    # "group" is a pure GUI-layout hint (gui.py groups Command Centre
    # buttons into two rows so all 8 stay visible regardless of window
    # width -- see CHANGES_v21.md). It has no effect on dispatch.
    "start_server_room": {
        "level": "scl",
        "path": "current_task",
        "label": "Layer 2 · Start",
        "group": "layer",
        "destructive": False,
    },
    "start_server_instance": {
        "level": "icl",
        "path": "gui_control",
        "label": "Layer 3 · Start",
        "group": "layer",
        "destructive": False,
    },
    "shutdown_server_instance": {
        "level": "icl",
        "path": "gui_control",
        "label": "Layer 3 · Stop",
        "group": "layer",
        "destructive": False,
    },
    "shutdown_server": {
        "level": "scl",
        "path": "current_task",
        "label": "Layer 2 · Stop",
        "group": "layer",
        "destructive": True,
    },
    "shutdown_layer1": {
        "level": "scl",
        "path": "current_task",
        "label": "Layer 1 · Stop (Remote)",
        "group": "layer",
        "destructive": True,
    },

    "force_startup": {
        "level": "scl",
        "path": "current_task",
        "label": "Force Startup",
        "group": "cascade",
        "destructive": False,
    },
    "force_restart_server": {
        "level": "scl",
        "path": "current_task",
        "label": "Force Restart",
        "group": "cascade",
        "destructive": True,
    },
    "force_shutdown": {
        "level": "scl",
        "path": "current_task",
        "label": "Force Shutdown",
        "group": "cascade",
        "destructive": True,
    },
}

# NOTE on 'restart_server_instance' (icl_handlers/restart_server_instance.py):
# the handler file is left in place (it's harmless, self-contained, and
# still correct) but is no longer registered above / no longer exposed as
# a Command Centre button. It predates the clean on/off split below and is
# superseded by the combination of:
#   - start_server_instance   (pure Layer 3 ON,  new)
#   - shutdown_server_instance (pure Layer 3 OFF, unchanged)
#   - force_restart_server     (full vice-versa cascade, rewritten)
# Re-registering it is safe if a plain "toggle Layer 3" button is ever
# wanted again -- nothing else in this file set depends on it being absent.

# NOTE on 'restart_server_instance' (icl_handlers/restart_server_instance.py):
# the handler file is left in place (it's harmless, self-contained, and
# still correct) but is no longer registered above / no longer exposed as
# a Command Centre button. It predates the clean on/off split below and is
# superseded by the combination of:
#   - start_server_instance   (pure Layer 3 ON,  new)
#   - shutdown_server_instance (pure Layer 3 OFF, unchanged)
#   - force_restart_server     (full vice-versa cascade, rewritten)
# Re-registering it is safe if a plain "toggle Layer 3" button is ever
# wanted again -- nothing else in this file set depends on it being absent.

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
