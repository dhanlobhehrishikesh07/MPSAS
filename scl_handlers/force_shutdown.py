import debug_logger as log
from scl_handlers import _drain_wait, shutdown_server, shutdown_layer1


def execute(args, device_name):
    """The full cascade, back layer to front: Layer 3 off, then Layer 2
    off, then Layer 1 off -- ending with the initiator process itself
    exiting. This is a deliberate, complete power-down: nothing on this
    box restarts automatically afterward (matches "force shutdown", not
    a bounce -- see force_restart_server.py for that).

    Layer 3 is asked to stop THROUGH Layer 2 first (the icl bridge),
    before Layer 2's process is killed, on purpose: this gives the core
    sync engine a chance to finish/flush in-flight work cleanly instead
    of having its threads yanked out from under it by an OS-level
    process.terminate(). (6D-2: the wait follows the saved drain time.) If Layer 2 isn't actually running, the icl
    bridge just times out quickly (nothing is listening) and the
    cascade still proceeds -- Layer 2 already being down means Layer 3
    already is too.
    """
    log.debug(f"[SCL:ForceShutdown] execute() called for device={device_name} args={args}")
    steps = []

    # Task 6D-2: wait for the drain by the one saved rule (drain time + 15 s,
    # or progress-watching with a 10-minute cap in until-done mode), never
    # the old blind 15 s. A cut is loud, never silent.
    drain = _drain_wait.stop_layer3(device_name)
    steps.append(f"Layer 3: {drain['summary']}")

    l2_result = shutdown_server.execute(args, device_name)
    steps.append(f"Layer 2: {l2_result.get('status')}")

    l1_result = shutdown_layer1.execute(args, device_name)
    steps.append(f"Layer 1: {l1_result.get('status')}")

    log.info(f"[SCL:ForceShutdown] cascade complete: {steps}")
    return {"status": "success", "msg": "Force shutdown complete — " + "; ".join(steps)}
