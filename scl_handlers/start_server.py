import subprocess
import os
import psutil

def execute(args, device_name):
    # 1. Check if the server is already running
    if os.path.exists("current_run.pid"):
        try:
            with open("current_run.pid", "r") as f:
                pid = int(f.read().strip())
            if psutil.pid_exists(pid):
                return {"status": "failed", "msg": "Server is already running."}
            else:
                # Stale PID file, clean it up and proceed
                os.remove("current_run.pid")
        except Exception:
            os.remove("current_run.pid")
    
    # 2. Launch main.py with the auto-start flag
    try:
        print("Launching main.py with --auto-start...")
        process = subprocess.Popen(["python", "main.py", "--auto-start"])
        
        # 3. Save the Process ID (PID) so we can shut it down later
        with open("current_run.pid", "w") as f:
            f.write(str(process.pid))
            
        return {"status": "success", "msg": "GUI launched and started successfully."}
    except Exception as e:
        return {"status": "failed", "msg": f"Failed to start server: {str(e)}"}