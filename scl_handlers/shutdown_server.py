import psutil
import os

def execute(args, device_name):
    # 1. Check if we know the PID of the running server
    if not os.path.exists("current_run.pid"):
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
        else:
            msg = "Server was not running, but PID file existed."
            
        # 4. Clean up the file
        os.remove("current_run.pid")
        return {"status": "success", "msg": msg}
        
    except Exception as e:
        # If it fails, clean up the file anyway to prevent infinite locks
        if os.path.exists("current_run.pid"):
            os.remove("current_run.pid")
        return {"status": "failed", "msg": f"Error during shutdown: {str(e)}"}