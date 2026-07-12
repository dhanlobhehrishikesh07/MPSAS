import subprocess
import os
import psutil

import debug_logger as log
from scl_handlers import _pid_lock


def execute(args, device_name):
    log.debug(f"[SCL:StartServer] execute() called for device={device_name} args={args}")

    # 1. Check if the server is already running
    if os.path.exists("current_run.pid"):
        try:
            with open("current_run.pid", "r") as f:
                pid = int(f.read().strip())
            if psutil.pid_exists(pid):
                log.warning(f"[SCL:StartServer] server already running (pid={pid}) — refusing start")
                return {"status": "failed", "msg": "Server is already running."}
            else:
                # Stale PID file, clean it up and proceed
                log.info(f"[SCL:StartServer] stale pid={pid} found — removing current_run.pid")
                os.remove("current_run.pid")
        except Exception:
            log.warning("[SCL:StartServer] could not parse current_run.pid — removing it", exc_info=True)
            os.remove("current_run.pid")

    # 1b. Close the check-then-write race: without this, two near-
    # simultaneous start commands can both pass the "not running" check
    # above and both launch a process. Same protection start_server_room.py
    # already has; was missing here.
    if not _pid_lock.acquire():
        log.warning("[SCL:StartServer] another start is already in progress — refusing")
        return {"status": "failed", "msg": "Another start operation is already in progress."}

    # 2. Launch main.py with the auto-start flag
    try:
        print("Launching main.py with --auto-start...")
        log.info("[SCL:StartServer] launching main.py --auto-start")
        process = subprocess.Popen(["python", "main.py", "--auto-start"])

        # 3. Save the Process ID (PID) so we can shut it down later
        with open("current_run.pid", "w") as f:
            f.write(str(process.pid))
        log.info(f"[SCL:StartServer] launched successfully, pid={process.pid}")

        return {"status": "success", "msg": "GUI launched and started successfully."}
    except Exception as e:
        log.error(f"[SCL:StartServer] failed to start server: {e}", exc_info=True)
        return {"status": "failed", "msg": f"Failed to start server: {str(e)}"}
    finally:
        _pid_lock.release()