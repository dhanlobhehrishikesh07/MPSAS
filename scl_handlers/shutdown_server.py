import psutil
import os

import debug_logger as log


def execute(args, device_name):
    log.debug(f"[SCL:ShutdownServer] execute() called for device={device_name} args={args}")

    # 1. Check if we know the PID of the running server
    if not os.path.exists("current_run.pid"):
        log.debug("[SCL:ShutdownServer] no current_run.pid found — nothing to stop")
        return {"status": "success", "msg": "No server is running (No PID file found)."}

    try:
        # 2. Read the Process ID
        with open("current_run.pid", "r") as f:
            pid = int(f.read().strip())

        # 3. Find the process and forcefully kill it
        if psutil.pid_exists(pid):
            process = psutil.Process(pid)
            process.terminate()
            msg = "Server forcefully shut down."
            log.info(f"[SCL:ShutdownServer] terminated pid={pid}")
        else:
            msg = "Server was not running, but PID file existed."
            log.warning(f"[SCL:ShutdownServer] pid={pid} not running — stale PID file")

        # 4. Clean up the file
        os.remove("current_run.pid")
        log.debug("[SCL:ShutdownServer] current_run.pid removed")
        return {"status": "success", "msg": msg}

    except Exception as e:
        # If it fails, clean up the file anyway to prevent infinite locks
        log.error(f"[SCL:ShutdownServer] error during shutdown: {e}", exc_info=True)
        if os.path.exists("current_run.pid"):
            os.remove("current_run.pid")
            log.debug("[SCL:ShutdownServer] current_run.pid removed after error (prevent lock)")
        return {"status": "failed", "msg": f"Error during shutdown: {str(e)}"}