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
        # unless the caller explicitly overrides it. (v24: full_stop()/
        # full_start() now handle mark_offline/mark_online internally via
        # thread_manager -- this handler still never imports core.* or
        # sync_engine directly itself, same boundary as before.)
        name = (args.get("server_name") if args else None) or thread_manager.server_name
        if not name:
            return {"status": "failed", "msg": "No server_name available to restart with."}
        if was_running or thread_manager.state != "STOPPED":
            log.info("[ICL:RestartInstance] engine running — stopping then starting")
            handle = thread_manager.begin_stop()   # task 6D-1: dedicated closer
            from icl_handlers.shutdown_server_instance import wait_for_stop
            wait_for_stop(handle, thread_manager, (args or {}).get("_report_progress"))
            if handle.error:
                return {"status": "failed", "msg": f"Failed to stop before restart: {handle.error}"}
        thread_manager.full_start(name)
        log.info("[ICL:RestartInstance] engine (re)started (full_stop/full_start — v24)")
        return {
            "status": "success",
            "msg": "Instance restarted." if was_running else "Instance started (was already stopped).",
        }
    except Exception as e:
        log.error(f"[ICL:RestartInstance] failed: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to restart instance: {str(e)}"}
