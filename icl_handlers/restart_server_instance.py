import debug_logger as log


def execute(args, thread_manager):
    """Instance-level only. Applies the exact opposite of the engine's
    current state: if running, stop then start; if stopped, just start.
    Process/GUI is never touched -- only thread_manager's own public
    .start()/.stop() methods."""
    log.debug(f"[ICL:RestartInstance] execute() called args={args}")

    try:
        was_running = thread_manager.is_running()
        # Reuse whatever server_name the engine was last configured with,
        # unless the caller explicitly overrides it -- this instance was
        # already registered/marked online by whatever originally started
        # it, so we don't need (and deliberately don't call) core.* here.
        name = (args.get("server_name") if args else None) or thread_manager.server_name
        if not name:
            return {"status": "failed", "msg": "No server_name available to restart with."}
        if was_running:
            log.info("[ICL:RestartInstance] engine running — stopping then starting")
            thread_manager.stop()
        thread_manager.start(name)
        log.info("[ICL:RestartInstance] engine (re)started")
        return {
            "status": "success",
            "msg": "Instance restarted." if was_running else "Instance started (was already stopped).",
        }
    except Exception as e:
        log.error(f"[ICL:RestartInstance] failed: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to restart instance: {str(e)}"}
