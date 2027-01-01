# A5 part 26 notes: remaining Python (D-008, A5 session 1 of 6)
## auto_6d4_gui.py (277 lines, read in full again, then run)
Purpose: driver for 6D-4 checks 1, 2, 3a, 3b. Starts the real window, presses Stop, Force stop or X, writes a verdict.
Run under a real Tk loop with the real gui.App and ServerThreadManager; the core was a fake (A5za_checks.py).
- Control: with the file name in the log all four checks pass.
- File name never logged, something else holding the stop: 2, 3a, 3b pass; 1 passed once and failed once (F-145).
- Nothing in flight: 1 passes; 2, 3a, 3b fail.
- A stop step that raises: check 1 still passes (F-146).
Checks 4 and 5 in auto_6d4.py require "upload seen" in the verdict; checks 1 to 3b do not.
The report does print the note "no upload was in flight" beside such a PASS.
For old 6D-4 reports: a PASS carrying that note does not prove the check.
Also by reading: F-147, F-148. Tools: tkinter, PIL ImageGrab, subprocess caller auto_6d4.py, reads logs/server_debug.log.
## Archived test_gui.py, two copies (719 and 895 lines)
Later copy read in full; earlier copy covered by reading the full diff (every other line is identical).
Purpose: generate test data with SHA-256 receipts and verify a transferred copy. Standard library only.
The later copy adds the mixed workload set. No current file refers to the tool.
Security: writes random data under the chosen folder, overwriting its own file names without asking; reads the
paths listed in receipt.json. detect-secrets 1.5.0: no hits in the three files.
Verifier behaviour tested in both copies (A5za_testgui.py): F-149 to F-152.
