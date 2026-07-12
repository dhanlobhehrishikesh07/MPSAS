import debug_logger as log
import core


def execute(args, thread_manager):
    """Instance-level only. Calls the exact same public method the GUI's
    Stop button already calls. Never imports sync_engine directly -- it
    only ever touches thread_manager's existing public surface (plus the
    single core.mark_offline() write below -- see BUGFIX note)."""
    log.debug(f"[ICL:ShutdownInstance] execute() called args={args}")

    if not thread_manager.is_running():
        log.debug("[ICL:ShutdownInstance] core engine already stopped — no-op")
        return {"status": "success", "msg": "Core engine was already stopped."}

    try:
        thread_manager.stop()
        # BUGFIX (v23.3): see start_server_instance.py -- this remote path
        # stopped the real engine but never cleared Online_Servers_Activated,
        # so Command Centre / Servers tab / Dashboard kept showing this
        # device as online forever. thread_manager.server_name is set once
        # Layer 3 has run at all on this device; _device_name (injected by
        # icl_loader.py) is the fallback for the rare case it isn't.
        name = thread_manager.server_name or (args.get("_device_name") if args else None)
        if name:
            core.mark_offline(name)
        else:
            log.warning("[ICL:ShutdownInstance] no server_name available — could not clear online flag")
        log.info("[ICL:ShutdownInstance] core engine stopped")
        return {"status": "success", "msg": "Core engine stopped (process still running)."}
    except Exception as e:
        log.error(f"[ICL:ShutdownInstance] failed to stop: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to stop core engine: {str(e)}"}
