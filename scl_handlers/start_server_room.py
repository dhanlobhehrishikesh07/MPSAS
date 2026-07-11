import subprocess
import os
import psutil

import debug_logger as log
from scl_handlers import _pid_lock


def execute(args, device_name):
    """Process-level only: launches main.py WITHOUT --auto-start, so the
    GUI opens but the core sync engine (thread_manager) stays idle until
    something at the icl layer starts it. This is the 'room only' action
    -- see system_actions.py for the full naming scheme."""
    log.debug(f"[SCL:StartServerRoom] execute() called for device={device_name} args={args}")

    if os.path.exists("current_run.pid"):
        try:
            with open("current_run.pid", "r") as f:
                pid = int(f.read().strip())
            if psutil.pid_exists(pid):
                log.warning(f"[SCL:StartServerRoom] already running (pid={pid}) — refusing")
                return {"status": "failed", "msg": "Server process is already running."}
            os.remove("current_run.pid")
        except Exception:
            log.warning("[SCL:StartServerRoom] could not parse current_run.pid — removing it", exc_info=True)
            if os.path.exists("current_run.pid"):
                os.remove("current_run.pid")

    if not _pid_lock.acquire():
        log.warning("[SCL:StartServerRoom] another start is already in progress — refusing")
        return {"status": "failed", "msg": "Another start operation is already in progress."}

    try:
        log.info("[SCL:StartServerRoom] launching main.py (no --auto-start)")
        process = subprocess.Popen(["python", "main.py"])
        with open("current_run.pid", "w") as f:
            f.write(str(process.pid))
        log.info(f"[SCL:StartServerRoom] launched successfully, pid={process.pid}")
        return {"status": "success", "msg": "Process launched (core engine idle)."}
    except Exception as e:
        log.error(f"[SCL:StartServerRoom] failed to launch: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to launch process: {str(e)}"}
    finally:
        _pid_lock.release()
