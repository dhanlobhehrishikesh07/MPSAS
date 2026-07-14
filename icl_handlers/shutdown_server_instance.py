import debug_logger as log


def execute(args, thread_manager):
    """Instance-level only. Calls the exact same public method the GUI's
    Stop button already calls. Never imports sync_engine directly -- it
    only ever touches thread_manager's existing public surface."""
    log.debug(f"[ICL:ShutdownInstance] execute() called args={args}")

    if not thread_manager.is_running():
        log.debug("[ICL:ShutdownInstance] core engine already stopped — no-op")
        return {"status": "success", "msg": "Core engine was already stopped."}

    try:
        thread_manager.stop()
        log.info("[ICL:ShutdownInstance] core engine stopped")
        return {"status": "success", "msg": "Core engine stopped (process still running)."}
    except Exception as e:
        log.error(f"[ICL:ShutdownInstance] failed to stop: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to stop core engine: {str(e)}"}
