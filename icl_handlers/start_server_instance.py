import debug_logger as log


def execute(args, thread_manager):
    """Instance-level only, idempotent: turns Layer 3 (the core sync
    engine) ON if it isn't already running. Unlike restart_server_instance
    (kept but no longer exposed -- see system_actions.py), this never
    stops an already-running engine. It's the pure 'Layer 3 turn on'
    counterpart to shutdown_server_instance's pure 'Layer 3 turn off'.
    Process/GUI is never touched -- only thread_manager's own public
    .full_start()/.is_running() methods (v24: full_start() replaces bare
    start() so this does the exact same ensure_dirs/register_server/
    mark_online/start sequence the local GUI button does)."""
    log.debug(f"[ICL:StartInstance] execute() called args={args}")

    if thread_manager.is_running():
        log.debug("[ICL:StartInstance] core engine already running — no-op")
        return {"status": "success", "msg": "Core engine was already running."}

    try:
        # Reuse whatever server_name the engine was last configured with,
        # unless the caller explicitly overrides it -- same pattern as
        # restart_server_instance.py.
        #
        # BUGFIX (v21): thread_manager.server_name starts out as "" and only
        # ever gets set once Layer 3 has been started at least once *locally*
        # on this device (via the on-screen Start Server button). That made
        # the remote "Layer 3 · Start" Command Centre button silently fail
        # with "No server_name available to start with." on exactly the
        # devices you'd actually want to use it on -- a device whose Layer 3
        # has never been started before. Falling back to this device's own
        # identity (injected by icl_loader.py as args["_device_name"]) fixes
        # that: it's the same value the local Start button already defaults
        # to, so remote-start now behaves identically to a first local start.
        name = (
            (args.get("server_name") if args else None)
            or thread_manager.server_name
            or (args.get("_device_name") if args else None)
        )
        if not name:
            return {"status": "failed", "msg": "No server_name available to start with."}
        thread_manager.full_start(name)
        log.info("[ICL:StartInstance] core engine started (full_start — v24)")
        return {"status": "success", "msg": "Core engine started."}
    except Exception as e:
        log.error(f"[ICL:StartInstance] failed to start: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to start core engine: {str(e)}"}
