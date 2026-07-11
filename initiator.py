import time
import importlib
import traceback
import threading
import os
import sys
import psutil
import shutil
from pathlib import Path
import firebase_admin
from firebase_admin import credentials, db

# ── Force Python to run in the directory where this script is located ──
_APP_DIR = Path(__file__).parent.resolve()
if str(_APP_DIR) not in sys.path:
    sys.path.insert(0, str(_APP_DIR))
os.chdir(str(_APP_DIR))
# ───────────────────────────────────────────────────────────────────────

import debug_logger as log
from system_actions import ACTIONS

log.section("INITIATOR BOOT")
log.info(f"[Initiator:Boot] app dir: {_APP_DIR}")


# ── 1. Initialization ──────────────────────────────────────────────
def init_firebase():
    print("Initializing Firebase for Initiator...")
    log.debug("[Initiator:Firebase] init_firebase() called")
    try:
        cred = credentials.Certificate("serviceAccountKey.json")
        if not firebase_admin._apps:
            firebase_admin.initialize_app(cred, {
                'databaseURL': 'https://oneclickserver-new-default-rtdb.firebaseio.com/'
            })
            log.info("[Initiator:Firebase] firebase_admin app initialized")
        else:
            log.debug("[Initiator:Firebase] firebase_admin app already initialized — skipping")
    except Exception:
        log.error("[Initiator:Firebase] init_firebase() failed", exc_info=True)
        raise
    print("Firebase connected.")
    log.info("[Initiator:Firebase] Firebase connected")

def get_device_name():
    import socket
    hostname = socket.gethostname()
    folder_name = _APP_DIR.name
    name = f"{hostname}_{folder_name}"
    log.debug(f"[Initiator:Identity] device name resolved: {name}")
    return name

def initialize_database_nodes(device_name):
    """Creates the Firebase directories so they are visible in the web console."""
    print("Checking Firebase database structures...")
    log.debug(f"[Initiator:DBNodes] checking structures for device={device_name}")

    try:
        # 1. Ensure the Command directory exists
        cmd_ref = db.reference(f"/System_Commands/{device_name}")
        if not cmd_ref.get():
            print(f"Creating command directory for {device_name}...")
            log.info(f"[Initiator:DBNodes] creating command directory for {device_name}")
            cmd_ref.set({
                "current_task": {
                    "action": "idle",
                    "status": "completed",
                    "args": {"note": "This node was auto-created. Change action to start_server and status to pending."}
                }
            })
        else:
            log.debug(f"[Initiator:DBNodes] command directory already exists for {device_name}")

        # NOTE: an "All_Servers" broadcast node used to be created here.
        # It was superseded by the checkbox multi-select fan-out design
        # (command_center.py sends individual per-device writes instead
        # of one shared broadcast node), so it's no longer created. If
        # it still exists in your live Firebase from an earlier version,
        # it's safe to delete manually via the console -- nothing reads
        # it anymore.
    except Exception:
        log.error("[Initiator:DBNodes] initialize_database_nodes() failed", exc_info=True)
        raise

# ── 2. The Command Listener ────────────────────────────────────────
# ── 2. The Command Listener ────────────────────────────────────────
def process_command(event):
    # When anything changes, fetch the whole "current_task" object directly
    device_name = get_device_name()
    firebase_path = f"/System_Commands/{device_name}/current_task"

    log.debug(f"[Initiator:Command] stream event received, checking {firebase_path}")
    full_data = db.reference(firebase_path).get()

    if not full_data or not isinstance(full_data, dict):
        log.debug("[Initiator:Command] no current_task payload — ignoring event")
        return

    action = full_data.get("action")
    status = full_data.get("status")
    args = full_data.get("args", {})

    # Only run commands that are marked as "pending"
    if status != "pending":
        log.debug(f"[Initiator:Command] task status='{status}' (not 'pending') — skipping")
        return

    # Reject anything that isn't a known process-level (scl) action --
    # this is the cross-check against system_actions.py that keeps an
    # icl-level action from ever accidentally being dispatched here.
    if action not in ACTIONS or ACTIONS[action]["level"] != "scl":
        log.warning(f"[Initiator:Command] '{action}' is not a valid scl action — ignoring")
        db.reference(firebase_path).update({"status": "failed", "result_msg": "Not a valid process-level action."})
        return

    print(f"\n[INITIATOR] New command received from Firebase: '{action}'")
    log.info(f"[Initiator:Command] new command received: action='{action}' args={args}")

    # Mark as in_progress immediately so we don't trigger it twice
    db.reference(firebase_path).update({"status": "in_progress"})
    log.debug(f"[Initiator:Command] '{action}' marked in_progress")

    # Run the actual handler on its own thread so a slow action (e.g. a
    # server that takes a while to shut down) never blocks this listener
    # from picking up further Firebase events for this device.
    threading.Thread(
        target=_run_scl_handler,
        args=(action, args, device_name, firebase_path),
        daemon=True,
    ).start()


def _run_scl_handler(action, args, device_name, firebase_path):
    try:
        # Dynamically load the python script from scl_handlers/
        module_name = f"scl_handlers.{action}"
        handler_module = importlib.import_module(module_name)

        # Reload ensures we get the latest version if you just edited the file
        importlib.reload(handler_module)
        log.debug(f"[Initiator:Command] handler module '{module_name}' loaded/reloaded")

        # Run the execute() function inside the handler
        result = handler_module.execute(args, device_name)
        log.debug(f"[Initiator:Command] '{action}' execute() returned: {result}")

        # Tell Firebase we finished
        db.reference(firebase_path).update({
            "status": result.get("status", "completed"),
            "result_msg": result.get("msg", "Done")
        })
        print(f"[INITIATOR] Command '{action}' finished: {result.get('msg')}")
        log.info(f"[Initiator:Command] '{action}' finished: {result.get('msg')} (status={result.get('status', 'completed')})")

    except ImportError:
        print(f"[ERROR] No SCL script named '{action}.py' found in scl_handlers folder.")
        log.error(f"[Initiator:Command] no SCL script named '{action}.py' in scl_handlers/", exc_info=True)
        db.reference(firebase_path).update({"status": "failed", "result_msg": "Command not recognized."})
    except Exception as e:
        print(f"[ERROR] Command '{action}' crashed: {e}")
        traceback.print_exc()
        log.error(f"[Initiator:Command] '{action}' crashed: {e}", exc_info=True)
        db.reference(firebase_path).update({"status": "failed", "result_msg": str(e)})

# ── 3. Telemetry Heartbeat ─────────────────────────────────────────
def telemetry_loop(device_name):
    """Runs forever in the background, updating Firebase every 60 seconds."""
    telemetry_path = f"/System_Telemetry/{device_name}"
    print(f"[TELEMETRY] Heartbeat started. Streaming health to {telemetry_path}")
    log.info(f"[Initiator:Telemetry] heartbeat loop started, target={telemetry_path}")

    # We do a quick initial push so it appears in the console instantly
    first_run = True 
    
    while True:
        try:
            total, used, free = shutil.disk_usage("/")
            
            core_running = False
            if os.path.exists("current_run.pid"):
                try:
                    with open("current_run.pid", "r") as f:
                        pid_str = f.read().strip()
                        if pid_str:
                            pid = int(pid_str)
                            if psutil.pid_exists(pid):
                                core_running = True
                            else:
                                os.remove("current_run.pid")
                                log.debug("[Initiator:Telemetry] stale current_run.pid removed (process not running)")
                except Exception:
                    log.warning("[Initiator:Telemetry] could not read/validate current_run.pid", exc_info=True)

            payload = {
                "status": "Online",
                "core_engine_running": core_running,
                "cpu_percent": psutil.cpu_percent(interval=1),
                "ram_used_mb": round(psutil.virtual_memory().used / (1024 * 1024), 2),
                "disk_free_gb": round(free / (1024**3), 2),
                "disk_total_gb": round(total / (1024**3), 2),
                "disk_percent_full": round((used / total) * 100, 2),
                "last_ping_timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
            }
            
            db.reference(telemetry_path).set(payload)
            log.debug(f"[Initiator:Telemetry] heartbeat sent: core_running={core_running} "
                      f"cpu={payload['cpu_percent']}% ram={payload['ram_used_mb']}MB "
                      f"disk_free={payload['disk_free_gb']}GB")

        except Exception as e:
            print(f"[TELEMETRY ERROR] Could not send heartbeat: {e}")
            log.error(f"[Initiator:Telemetry] could not send heartbeat: {e}", exc_info=True)

        # Wait 60 seconds (but skip wait on the very first loop so UI updates instantly)
        if first_run:
            first_run = False
        else:
            time.sleep(60)

# ── 4. Main Loop ───────────────────────────────────────────────────
if __name__ == "__main__":
    init_firebase()
    my_device = get_device_name()

    # NEW: Create the directories automatically
    initialize_database_nodes(my_device)

    # Start the telemetry loop in the background
    threading.Thread(target=telemetry_loop, args=(my_device,), daemon=True).start()
    log.debug("[Initiator:Main] telemetry thread launched")

    firebase_path = f"/System_Commands/{my_device}/current_task"
    print(f"\n[INITIATOR RUNNING as '{my_device}']")
    print(f"Waiting for SCL commands at: {firebase_path}")
    log.info(f"[Initiator:Main] running as '{my_device}', listening at {firebase_path}")

    # Attach listener. Whenever Firebase data changes, run process_command()
    db.reference(firebase_path).listen(process_command)
    log.debug("[Initiator:Main] Firebase command listener attached")

    # Keep the program alive forever
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nInitiator shutting down...")
        log.info(f"[Initiator:Main] KeyboardInterrupt — shutting down, marking '{my_device}' offline")
        db.reference(f"/System_Telemetry/{my_device}/status").set("Offline")