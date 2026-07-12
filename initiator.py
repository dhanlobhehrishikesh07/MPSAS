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

# ── Auto-launch config ─────────────────────────────────────────────
# initiator.py is layer 1 -- the one process that must always be started
# manually and can never be started remotely. Everything downstream of it
# (main.py's GUI, and the core sync engine inside it) CAN now come up
# automatically from this single manual step, so a fresh machine only
# needs one human action, not a manual start + a separate Firebase/console
# command to get main.py registered with a tracked PID.
#
# AUTO_LAUNCH_MAIN_ON_BOOT: set False to go back to the old behavior
# (initiator just listens; main.py must be launched via an scl command
# or manually -- see the PID-tracking caveat for manual launches).
#
# AUTO_LAUNCH_MODE:
#   "room"        -> launch main.py WITHOUT --auto-start (GUI + PID
#                    registered, core engine stays idle until something
#                    at the icl layer or the Start button turns it on).
#   "instantiate" -> launch main.py WITH --auto-start (GUI up AND core
#                    engine starts immediately).
# Deliberately not hardcoded to "instantiate": a fresh boot may want the
# operator (local or remote) to choose when the core engine actually
# starts, rather than always starting eagerly.
AUTO_LAUNCH_MAIN_ON_BOOT = True
AUTO_LAUNCH_MODE = "room"

# How often the telemetry heartbeat writes to Firebase. Lower = the
# Command Centre's layer dots and "last heartbeat" column feel more
# alive; higher = fewer Firebase writes. 20s is a light write load and
# gives the GUI's own staleness check (see gui.py _CC_STALE_AFTER_SECONDS)
# comfortable headroom to tell "a bit slow" from "actually dead".
HEARTBEAT_INTERVAL_SECONDS = 20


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
def _check_layer2_gui_running():
    """Layer 2: is main.py's GUI process actually alive? Tracked via
    current_run.pid, which is only ever written by scl_handlers/ when it
    launches main.py (bootstrap auto-launch and a remote start command
    both go through the same handler -- see AUTO_LAUNCH_MAIN_ON_BOOT
    above -- so this check is identical either way)."""
    running = False
    if os.path.exists("current_run.pid"):
        try:
            with open("current_run.pid", "r") as f:
                pid_str = f.read().strip()
                if pid_str:
                    pid = int(pid_str)
                    if psutil.pid_exists(pid):
                        running = True
                    else:
                        os.remove("current_run.pid")
                        log.debug("[Initiator:Telemetry] stale current_run.pid removed (process not running)")
        except Exception:
            log.warning("[Initiator:Telemetry] could not read/validate current_run.pid", exc_info=True)
    return running


def _check_layer3_core_sync_running(device_name):
    """Layer 3: has the core sync engine actually been instantiated
    (thread_manager.start() -> core.start_infrastructure_stream())?
    That function -- and ONLY that function, inside main.py's own
    process -- writes /Online_Servers_Activated/{device}. initiator.py
    can't call thread_manager directly (cross-process), so it just reads
    the one node that function is the sole writer of. This keeps the
    'don't touch sync_engine' guarantee: initiator only ever performs a
    read here, and imports nothing from sync_engine."""
    try:
        return bool(db.reference(f"Online_Servers_Activated/{device_name}").get())
    except Exception:
        log.warning("[Initiator:Telemetry] could not read Online_Servers_Activated for layer3 status", exc_info=True)
        return False


def telemetry_loop(device_name):
    """Runs forever in the background, updating Firebase every
    HEARTBEAT_INTERVAL_SECONDS. Reports the true state of all three
    layers every tick, so the Command Centre can build its tabular
    Layer 1 / Layer 2 / Layer 3 view straight from this one node:

      layer1_initiator_active   -- always True while this loop is
                                    writing at all (this process IS
                                    layer 1; the GUI additionally treats
                                    a heartbeat as stale, not just
                                    "false", if last_ping_timestamp gets
                                    too old -- see gui.py).
      layer2_gui_running        -- main.py's GUI process is alive.
      layer3_core_sync_running  -- the core sync engine has actually
                                    been instantiated (not just the GUI
                                    process existing in "room" mode).
      core_engine_running       -- kept for backward compatibility with
                                    anything already reading this field;
                                    same value as layer2_gui_running
                                    (its original, if ambiguously named,
                                    meaning).
    """
    telemetry_path = f"/System_Telemetry/{device_name}"
    print(f"[TELEMETRY] Heartbeat started. Streaming health to {telemetry_path}")
    log.info(f"[Initiator:Telemetry] heartbeat loop started, target={telemetry_path}, "
             f"interval={HEARTBEAT_INTERVAL_SECONDS}s")

    # We do a quick initial push so it appears in the console instantly
    first_run = True 
    
    while True:
        try:
            total, used, free = shutil.disk_usage("/")

            layer2_gui_running = _check_layer2_gui_running()
            layer3_core_sync_running = _check_layer3_core_sync_running(device_name)

            payload = {
                "status": "Online",
                "layer1_initiator_active": True,
                "layer2_gui_running": layer2_gui_running,
                "layer3_core_sync_running": layer3_core_sync_running,
                "core_engine_running": layer2_gui_running,  # back-compat alias
                "cpu_percent": psutil.cpu_percent(interval=1),
                "ram_used_mb": round(psutil.virtual_memory().used / (1024 * 1024), 2),
                "disk_free_gb": round(free / (1024**3), 2),
                "disk_total_gb": round(total / (1024**3), 2),
                "disk_percent_full": round((used / total) * 100, 2),
                "last_ping_timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
            }
            
            db.reference(telemetry_path).set(payload)
            log.debug(f"[Initiator:Telemetry] heartbeat sent: L2={layer2_gui_running} L3={layer3_core_sync_running} "
                      f"cpu={payload['cpu_percent']}% ram={payload['ram_used_mb']}MB "
                      f"disk_free={payload['disk_free_gb']}GB")

        except Exception as e:
            print(f"[TELEMETRY ERROR] Could not send heartbeat: {e}")
            log.error(f"[Initiator:Telemetry] could not send heartbeat: {e}", exc_info=True)

        # Wait between heartbeats (but skip wait on the very first loop so UI updates instantly)
        if first_run:
            first_run = False
        else:
            time.sleep(HEARTBEAT_INTERVAL_SECONDS)

# ── 4. Main Loop ───────────────────────────────────────────────────
if __name__ == "__main__":
    init_firebase()
    my_device = get_device_name()

    # NEW: Create the directories automatically
    initialize_database_nodes(my_device)

    # Start the telemetry loop in the background
    threading.Thread(target=telemetry_loop, args=(my_device,), daemon=True).start()
    log.debug("[Initiator:Main] telemetry thread launched")

    # ── Auto-launch main.py on this, initiator's own first boot ────────
    # Reuses the exact same scl_handlers.execute() function a remote
    # start_server/start_server_room command would call -- so a bootstrap
    # launch and a remote-triggered launch register current_run.pid the
    # same way, through the same code path. No duplicated launch logic.
    if AUTO_LAUNCH_MAIN_ON_BOOT:
        log.section("AUTO-LAUNCH MAIN.PY")
        try:
            if AUTO_LAUNCH_MODE == "instantiate":
                from scl_handlers import start_server as _auto_handler
            else:
                from scl_handlers import start_server_room as _auto_handler
            _result = _auto_handler.execute(args={}, device_name=my_device)
            log.info(f"[Initiator:AutoLaunch] mode='{AUTO_LAUNCH_MODE}' result={_result}")
        except Exception as e:
            log.error(f"[Initiator:AutoLaunch] failed: {e}", exc_info=True)
    # ─────────────────────────────────────────────────────────────────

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