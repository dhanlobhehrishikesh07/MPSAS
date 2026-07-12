import debug_logger as log
import core


def execute(args, thread_manager):
    """Instance-level only. Applies the exact opposite of the engine's
    current state: if running, stop then start; if stopped, just start.
    Process/GUI is never touched -- only thread_manager's own public
    .start()/.stop() methods."""
    log.debug(f"[ICL:RestartInstance] execute() called args={args}")

    try:
        was_running = thread_manager.is_running()
        # Reuse whatever server_name the engine was last configured with,
        # unless the caller explicitly overrides it.
        name = (args.get("server_name") if args else None) or thread_manager.server_name
        if not name:
            return {"status": "failed", "msg": "No server_name available to restart with."}
        if was_running:
            log.info("[ICL:RestartInstance] engine running — stopping then starting")
            thread_manager.stop()
        # BUGFIX (v23.4): same registration gap fixed in start_server_instance.py
        # -- ensure_dirs()/register_server() must run before the engine (re)starts
        # so Registered_Server_Locations/{name} and the Server/ working directory
        # are always present, whether this is a first start or a restart.
        core.ensure_dirs()
        core.register_server(name)
        thread_manager.start(name)
        # BUGFIX (v23.3, future-proofing): same gap as start_server_instance.py
        # -- currently no Command Centre button calls this handler, but if one
        # ever is wired up, it would hit the exact same stale-flag problem
        # without this. Cheap to fix now while the pattern is already applied
        # to its two siblings.
        core.mark_online(name)
        log.info("[ICL:RestartInstance] engine (re)started")
        return {
            "status": "success",
            "msg": "Instance restarted." if was_running else "Instance started (was already stopped).",
        }
    except Exception as e:
        log.error(f"[ICL:RestartInstance] failed: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to restart instance: {str(e)}"}
