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

# ── 1. Initialization ──────────────────────────────────────────────
def init_firebase():
    print("Initializing Firebase for Initiator...")
    cred = credentials.Certificate("serviceAccountKey.json")
    if not firebase_admin._apps:
        firebase_admin.initialize_app(cred, {
            'databaseURL': 'https://oneclickserver-abafa-default-rtdb.firebaseio.com/' 
        })
    print("Firebase connected.")

def get_device_name():
    import socket
    hostname = socket.gethostname()
    folder_name = _APP_DIR.name
    return f"{hostname}_{folder_name}"

def initialize_database_nodes(device_name):
    """Creates the Firebase directories so they are visible in the web console."""
    print("Checking Firebase database structures...")
    
    # 1. Ensure the Command directory exists
    cmd_ref = db.reference(f"/System_Commands/{device_name}")
    if not cmd_ref.get():
        print(f"Creating command directory for {device_name}...")
        cmd_ref.set({
            "current_task": {
                "action": "idle",
                "status": "completed",
                "args": {"note": "This node was auto-created. Change action to start_server and status to pending."}
            }
        })
    
    # 2. Create the All_Servers directory if it's missing
    all_ref = db.reference("/System_Commands/All_Servers")
    if not all_ref.get():
        all_ref.set({
            "current_task": {
                "action": "idle",
                "status": "completed"
            }
        })

# ── 2. The Command Listener ────────────────────────────────────────
# ── 2. The Command Listener ────────────────────────────────────────
def process_command(event):
    # When anything changes, fetch the whole "current_task" object directly
    device_name = get_device_name()
    firebase_path = f"/System_Commands/{device_name}/current_task"
    
    full_data = db.reference(firebase_path).get()
    
    if not full_data or not isinstance(full_data, dict):
        return

    action = full_data.get("action")
    status = full_data.get("status")
    args = full_data.get("args", {})
    
    # Only run commands that are marked as "pending"
    if status != "pending":
        return

    print(f"\n[INITIATOR] New command received from Firebase: '{action}'")

    try:
        # Mark as in_progress immediately so we don't trigger it twice
        db.reference(firebase_path).update({"status": "in_progress"})

        # Dynamically load the python script from scl_handlers/
        module_name = f"scl_handlers.{action}"
        handler_module = importlib.import_module(module_name)
        
        # Reload ensures we get the latest version if you just edited the file
        importlib.reload(handler_module)
        
        # Run the execute() function inside the handler
        result = handler_module.execute(args, device_name)
        
        # Tell Firebase we finished
        db.reference(firebase_path).update({
            "status": result.get("status", "completed"),
            "result_msg": result.get("msg", "Done")
        })
        print(f"[INITIATOR] Command '{action}' finished: {result.get('msg')}")

    except ImportError:
        print(f"[ERROR] No SCL script named '{action}.py' found in scl_handlers folder.")
        db.reference(firebase_path).update({"status": "failed", "result_msg": "Command not recognized."})
    except Exception as e:
        print(f"[ERROR] Command '{action}' crashed: {e}")
        traceback.print_exc()
        db.reference(firebase_path).update({"status": "failed", "result_msg": str(e)})

# ── 3. Telemetry Heartbeat ─────────────────────────────────────────
def telemetry_loop(device_name):
    """Runs forever in the background, updating Firebase every 60 seconds."""
    telemetry_path = f"/System_Telemetry/{device_name}"
    print(f"[TELEMETRY] Heartbeat started. Streaming health to {telemetry_path}")
    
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
                except Exception:
                    pass 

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
            
        except Exception as e:
            print(f"[TELEMETRY ERROR] Could not send heartbeat: {e}")
            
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
    
    firebase_path = f"/System_Commands/{my_device}/current_task"
    print(f"\n[INITIATOR RUNNING as '{my_device}']")
    print(f"Waiting for SCL commands at: {firebase_path}")
    
    # Attach listener. Whenever Firebase data changes, run process_command()
    db.reference(firebase_path).listen(process_command)
    
    # Keep the program alive forever
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nInitiator shutting down...")
        db.reference(f"/System_Telemetry/{my_device}/status").set("Offline")