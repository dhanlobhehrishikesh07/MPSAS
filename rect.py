import os
import tkinter as tk
from tkinter import filedialog, scrolledtext, messagebox
from datetime import datetime

try:
    import debug_logger as log
except ImportError:
    # rect.py can run standalone outside the main app folder; fall back to no-op logging
    class _NullLog:
        def __getattr__(self, _name):
            return lambda *a, **kw: None
    log = _NullLog()

class DirectoryScanner:
    def __init__(self, root):
        log.debug("[Rect:Init] DirectoryScanner initializing")
        self.root = root
        self.root.title("Deep Folder Scanner & Logger")
        self.root.geometry("600x500")

        # --- UI Elements ---
        tk.Label(root, text="Folder Scanner Utility", font=("Arial", 14, "bold")).pack(pady=10)
        
        btn_frame = tk.Frame(root)
        btn_frame.pack(pady=5)
        
        tk.Button(btn_frame, text="Select Folder & Start Scan", command=self.start_scan, 
                  bg="#4CAF50", fg="white", padx=20).pack(side=tk.LEFT, padx=5)

        tk.Label(root, text="Debug Log:").pack(anchor="w", padx=20)
        self.log_area = scrolledtext.ScrolledText(root, height=20, width=70, font=("Consolas", 9))
        self.log_area.pack(pady=5, padx=20)

    def log(self, message):
        """Adds a timestamped message to the GUI log (and mirrors it to debug_logger)."""
        timestamp = datetime.now().strftime("%H:%M:%S")
        self.log_area.insert(tk.END, f"[{timestamp}] {message}\n")
        self.log_area.see(tk.END)
        self.root.update_idletasks()
        log.debug(f"[Rect:GUI] {message}")

    def get_attributes(self, path):
        """Returns string representation of file attributes."""
        try:
            stats = os.stat(path)
            size = stats.st_size
            ctime = datetime.fromtimestamp(stats.st_ctime).strftime('%Y-%m-%d %H:%M:%S')
            
            # Check basic attributes
            attr = "Dir" if os.path.isdir(path) else "File"
            if not os.access(path, os.W_OK):
                attr += " | Read-Only"
            
            return f"Size: {size} bytes | Created: {ctime} | Type: {attr}"
        except Exception:
            log.warning(f"[Rect:Attributes] permission denied reading attributes for {path}", exc_info=True)
            return "Attributes: Permission Denied"

    def start_scan(self):
        folder_selected = filedialog.askdirectory()
        if not folder_selected:
            log.debug("[Rect:Scan] folder dialog cancelled — no scan started")
            return

        output_file = "directory_report.txt"
        log.info(f"[Rect:Scan] starting scan of '{folder_selected}' -> '{output_file}'")
        self.log(f"Starting scan: {folder_selected}")
        self.log(f"Saving to: {output_file}")

        folder_count = 0
        file_count = 0
        try:
            with open(output_file, "w", encoding="utf-8") as f:
                f.write(f"FULL DIRECTORY SCAN: {folder_selected}\n")
                f.write(f"Generated on: {datetime.now()}\n")
                f.write("-" * 80 + "\n\n")

                for root_dir, dirs, files in os.walk(folder_selected):
                    # Log folders
                    for name in dirs:
                        full_path = os.path.join(root_dir, name)
                        attrs = self.get_attributes(full_path)
                        f.write(f"[FOLDER] {full_path}\n    {attrs}\n\n")
                        self.log(f"Scanned Folder: {name}")
                        folder_count += 1

                    # Log files
                    for name in files:
                        full_path = os.path.join(root_dir, name)
                        attrs = self.get_attributes(full_path)
                        f.write(f"[FILE]   {full_path}\n    {attrs}\n\n")
                        self.log(f"Scanned File: {name}")
                        file_count += 1

            self.log("--- SCAN COMPLETE ---")
            log.info(f"[Rect:Scan] scan complete: {folder_count} folders, {file_count} files -> {output_file}")
            messagebox.showinfo("Success", f"Report saved to {output_file}")

        except Exception as e:
            self.log(f"ERROR: {str(e)}")
            log.error(f"[Rect:Scan] scan failed: {e}", exc_info=True)
            messagebox.showerror("Error", f"An error occurred: {e}")

if __name__ == "__main__":
    log.section("RECT.PY — DIRECTORY SCANNER STANDALONE START")
    root = tk.Tk()
    app = DirectoryScanner(root)
    root.mainloop()
    log.debug("[Rect:Main] mainloop exited")