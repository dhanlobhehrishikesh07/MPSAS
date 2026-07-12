import debug_logger as log
from scl_handlers import start_server


def execute(args, device_name):
    """Layer 2 + Layer 3, single forward pass: launches main.py with
    --auto-start, which brings the GUI up AND starts the core sync
    engine automatically ~1s after boot (see gui.py's own
    '--auto-start' handling, and start_server.py). No toggling, no
    teardown -- that's what force_restart_server.py is for.

    Layer 1 is deliberately untouched and unmentioned: it's already the
    thing running this handler, and per system_actions.py it can never
    be started remotely in the first place.
    """
    log.debug(f"[SCL:ForceStartup] execute() called for device={device_name} args={args}")
    result = start_server.execute(args, device_name)
    log.info(f"[SCL:ForceStartup] result: {result}")
    return result
