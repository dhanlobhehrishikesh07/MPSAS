import subprocess
import os
import time
import psutil

import debug_logger as log
from scl_handlers import _pid_lock


def execute(args, device_name):
    """Process-level restart, unconditional: kill whatever is currently
    running (if anything), then relaunch fresh with --auto-start. This
    is the destructive, 'apply exact opposite of current state at both
    layers' action -- always ends in a running, instantiated process,
    regardless of what state it started in."""
    log.debug(f"[SCL:ForceRestartServer] execute() called for device={device_name} args={args}")

    if not _pid_lock.acquire():
        log.warning("[SCL:ForceRestartServer] a start/restart is already in progress — refusing")
        return {"status": "failed", "msg": "Another start/restart operation is already in progress."}

    try:
        if os.path.exists("current_run.pid"):
            try:
                with open("current_run.pid", "r") as f:
                    pid = int(f.read().strip())
                if psutil.pid_exists(pid):
                    log.info(f"[SCL:ForceRestartServer] terminating existing pid={pid}")
                    psutil.Process(pid).terminate()
                    time.sleep(1.0)  # give the OS a moment to release the port/files
            except Exception:
                log.warning("[SCL:ForceRestartServer] error terminating existing process", exc_info=True)
            finally:
                if os.path.exists("current_run.pid"):
                    os.remove("current_run.pid")

        log.info("[SCL:ForceRestartServer] launching main.py --auto-start")
        process = subprocess.Popen(["python", "main.py", "--auto-start"])
        with open("current_run.pid", "w") as f:
            f.write(str(process.pid))
        log.info(f"[SCL:ForceRestartServer] relaunched successfully, pid={process.pid}")
        return {"status": "success", "msg": "Process force-restarted and instantiated."}
    except Exception as e:
        log.error(f"[SCL:ForceRestartServer] failed: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to force-restart: {str(e)}"}
    finally:
        _pid_lock.release()
