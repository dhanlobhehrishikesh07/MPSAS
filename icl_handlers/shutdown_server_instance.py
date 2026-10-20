import debug_logger as log

_STOPPED = "STOPPED"


def _drain_args(args):
    """Optional drain setting from the command: drain_mode == "until_done",
    or drain_deadline_s > 0. Anything else (or nothing): the engine uses
    the saved setting in engine_settings.json (the one wall rule)."""
    if not args:
        return {}
    if args.get("drain_mode") == "until_done":
        return {"drain_deadline_s": None}
    v = args.get("drain_deadline_s")
    if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
        return {"drain_deadline_s": float(v)}
    return {}


def wait_for_stop(handle, thread_manager, report, poll_s=1.0):
    """Wait for the closer to finish, passing the status board to `report`
    (a throttled progress writer, or None) about every poll_s. This thread
    never closes anything itself; the dedicated closer does (task 6D-1)."""
    while not handle.done.wait(timeout=poll_s):
        if report is not None:
            try:
                report(thread_manager.stop_status())
            except Exception as e:
                log.debug(f"[ICL:ShutdownInstance] progress report failed: {e}")


def execute(args, thread_manager):
    """Instance-level only. Never imports sync_engine directly -- it only
    touches thread_manager's public surface.

    Task 6D-1: the stop is handed to the thread manager's dedicated closer
    (begin_stop) and this handler only watches it, reporting progress while
    the drain runs. A second stop while one is closing joins the first
    ("already closing") instead of starting another. The drain time comes
    from engine_settings.json unless the command carries one.

    v24: uses full_stop semantics (the closer calls full_stop, which also
    marks the device offline)."""
    log.debug(f"[ICL:ShutdownInstance] execute() called")
    report = (args or {}).get("_report_progress")

    if thread_manager.state == _STOPPED:
        log.debug("[ICL:ShutdownInstance] core engine already stopped — no-op")
        return {"status": "success", "msg": "Core engine was already stopped."}

    try:
        handle = thread_manager.begin_stop(**_drain_args(args))
        joined = handle.requests > 1
        if joined:
            log.info("[ICL:ShutdownInstance] already closing - waiting for the running stop")
        wait_for_stop(handle, thread_manager, report)
        if handle.error:
            return {"status": "failed", "msg": f"Failed to stop core engine: {handle.error}"}
        drain = (handle.report or {}).get("drain") or {}
        result = drain.get("result", "clean")
        left = drain.get("files_left", 0)
        tail = "" if result == "clean" else f"; drain ended '{result}' with {left} file(s) left (saved for the next start)"
        log.info(f"[ICL:ShutdownInstance] core engine stopped (full_stop, drain={result})")
        return {"status": "success",
                "msg": ("Core engine stopped (process still running)" + tail + ".")}
    except Exception as e:
        log.error(f"[ICL:ShutdownInstance] failed to stop: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to stop core engine: {str(e)}"}
