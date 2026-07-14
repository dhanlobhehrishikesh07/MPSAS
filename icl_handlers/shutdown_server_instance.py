import debug_logger as log


def execute(args, thread_manager):
    """Instance-level only. Calls the exact same public method the GUI's
    Stop button already calls. Never imports sync_engine directly -- it
    only ever touches thread_manager's existing public surface.

    v24: switched from bare .stop() to .full_stop() -- .stop() alone
    never called core.mark_offline(), so a remote shutdown left
    Online_Servers_Activated/{device} stuck 'true' even though the
    engine had actually stopped (mirror of the Start-side telemetry
    gap). full_stop() closes that gap the same way full_start() does."""
    log.debug(f"[ICL:ShutdownInstance] execute() called args={args}")

    if not thread_manager.is_running():
        log.debug("[ICL:ShutdownInstance] core engine already stopped — no-op")
        return {"status": "success", "msg": "Core engine was already stopped."}

    try:
        thread_manager.full_stop()
        log.info("[ICL:ShutdownInstance] core engine stopped (full_stop — v24)")
        return {"status": "success", "msg": "Core engine stopped (process still running)."}
    except Exception as e:
        log.error(f"[ICL:ShutdownInstance] failed to stop: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to stop core engine: {str(e)}"}
