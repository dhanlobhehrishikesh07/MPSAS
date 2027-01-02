# C6: full read of the window and script files (6 files, 2605 lines)
Files: gui.py, auto_6d4_gui.py, main.py, run.bat, RUN_ALL_6D4.bat, tools/check_docs.py.
Level: reading. Simulated results: A5zu_checks.py, A5zu-results.txt (Linux, virtual screen, Python 3.12 and 3.9).
Related tests (GUI stop controller, GUI stop smoke): 50 passed.
Code the window calls was read only where a finding needed it; that is not its full read.
## New findings
F-240, F-241 (S2); F-239, F-242 to F-244, F-248, F-249 (S3); F-245 to F-247, F-250 to F-252, F-255 (S4); leads F-253, F-254.
## Already recorded, seen again
F-042, F-043, F-048, F-049, F-093 to F-101, F-144 to F-148.
## Checked and not recorded
- A stuck window is not counted as closed by auto_6d4_gui.py: the call into Tk blocks, so the suspicion was dropped.
  The same block means its timeouts may not fire while the window is stuck.
## Observations (no new row)
- main.py sets the console mode to 128 only, which also clears the other input flags (Ctrl+C handling). Not tried.
- main.py comments keep "[cite: ...]" markers.
- auto_6d4_gui.py does not copy the "window stopped answering" text into check 1 results.
- The transfer list reads chunk tables that stream threads update. Not reproduced.
## NOT CHECKED
Windows (both .bat files were not run); real Drive or Firebase; multi-device; long runs.
