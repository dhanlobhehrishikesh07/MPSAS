import debug_logger as log


def execute(args, thread_manager):
    """Instance-level only, idempotent: turns Layer 3 (the core sync
    engine) ON if it isn't already running. Unlike restart_server_instance
    (kept but no longer exposed -- see system_actions.py), this never
    stops an already-running engine. It's the pure 'Layer 3 turn on'
    counterpart to shutdown_server_instance's pure 'Layer 3 turn off'.
    Process/GUI is never touched -- only thread_manager's own public
    .start()/.is_running() methods."""
    log.debug(f"[ICL:StartInstance] execute() called args={args}")

    if thread_manager.is_running():
        log.debug("[ICL:StartInstance] core engine already running — no-op")
        return {"status": "success", "msg": "Core engine was already running."}

    try:
        # Reuse whatever server_name the engine was last configured with,
        # unless the caller explicitly overrides it -- same pattern as
        # restart_server_instance.py.
        name = (args.get("server_name") if args else None) or thread_manager.server_name
        if not name:
            return {"status": "failed", "msg": "No server_name available to start with."}
        thread_manager.start(name)
        log.info("[ICL:StartInstance] core engine started")
        return {"status": "success", "msg": "Core engine started."}
    except Exception as e:
        log.error(f"[ICL:StartInstance] failed to start: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to start core engine: {str(e)}"}
