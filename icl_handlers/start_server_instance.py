import debug_logger as log
import core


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
        # BUGFIX (v23.4): the local Start button (gui/app.py._start()) does
        # ensure_dirs() + register_server(name) + mark_online(name) +
        # thread_manager.start(name), in that order. This remote path was
        # only ever doing thread_manager.start() + mark_online() -- the
        # core sync engine genuinely started, but Registered_Server_Locations/
        # {name} never got written and the Server/ working directory never
        # got created, so the device showed up "online" (L3 LED green) with
        # no registration and nothing else in the app (Servers tab, project
        # discovery, etc.) recognizing it as a real registered server. Now
        # matches the local flow exactly.
        core.ensure_dirs()
        core.register_server(name)
        thread_manager.start(name)
        # BUGFIX (v23.3): Online_Servers_Activated/{device} is the one
        # Firebase flag initiator.py's telemetry loop reads to decide
        # layer3_core_sync_running (Command Centre's L3 LED, Servers tab,
        # Dashboard's online count). Only the local Start button used to
        # write it (core.mark_online in gui/app.py._start()) -- this remote
        # path started the real engine but never touched that flag, so the
        # rest of the system kept reporting stale state indefinitely.
        core.mark_online(name)
        log.info("[ICL:StartInstance] core engine started")
        return {"status": "success", "msg": "Core engine started."}
    except Exception as e:
        log.error(f"[ICL:StartInstance] failed to start: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to start core engine: {str(e)}"}
