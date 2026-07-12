import os
import threading
import time

from firebase_admin import db

import debug_logger as log


def execute(args, device_name):
    """Process-level, Layer 1 only: terminates the initiator.py process
    itself.

    This is deliberately the ONE-WAY half of Layer 1's remote control --
    per system_actions.py, Layer 1 can never be *started* remotely (it's
    the first remote listener; nothing would be alive to receive a
    "start layer 1" command), but it CAN be told to go away, e.g. for
    planned maintenance or decommissioning a box. Whoever needs it back
    has to physically/manually run initiator.py again.

    Layers 2 and 3 are NOT touched here on purpose -- this is the single
    "turn this one layer off" action. Use force_shutdown for the full
    cascade (Layer 3 -> Layer 2 -> Layer 1) that also cleans up the GUI
    process first.
    """
    log.debug(f"[SCL:ShutdownLayer1] execute() called for device={device_name} args={args}")

    try:
        db.reference(f"/System_Telemetry/{device_name}").update({
            "layer1_initiator_active": False,
            "status": "Offline",
        })
        log.info(f"[SCL:ShutdownLayer1] telemetry marked offline for {device_name}")
    except Exception as e:
        log.error(f"[SCL:ShutdownLayer1] failed to update telemetry: {e}", exc_info=True)

    def _die():
        # Short delay so the caller (initiator.py's _run_scl_handler)
        # still gets to write the "success" status back to
        # /System_Commands/.../current_task after execute() returns --
        # an immediate os._exit() here would race that write and could
        # leave the command looking permanently stuck at "in_progress".
        time.sleep(2.0)
        log.info("[SCL:ShutdownLayer1] initiator process exiting now")
        os._exit(0)

    threading.Thread(target=_die, daemon=True).start()

    return {
        "status": "success",
        "msg": "Layer 1 (initiator) shutting down; it will not restart automatically.",
    }
