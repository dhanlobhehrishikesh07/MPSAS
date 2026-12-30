# A5 part 3 reading notes (level: reading)
Read with comments, docstrings and log lines left out: stream_bridge, inventory, indexed_store, threads,
gui, gui_stop_controller, debug_logger, transfer, reconciliation, catch_up, replay.
F-043: initiator.py writes time.strftime local time; gui.py parses it and subtracts from its own local time.
F-044: debug_logger.py opens one FileHandler in append mode; no rotation handler is used.
F-048: `str(n) + "  ->  " + ", ".join(x) or "-"` applies `or` to the whole string, which is never empty.
F-049: gui.py _load_key copies the chosen file over serviceAccountKey.json, then calls init_firebase().

## Re-check of earlier work (same session)
Full tests: 470 passed, 13 skipped, 4 failed (the F-001 and F-002 tests), as recorded in A0 and A5.
A4_control, A4_transfer, A5_checks, A5b_sync and A5b_recheck rerun: same outcomes. The F-020 call count
varies by a few between runs (5843 to 5850).
These scripts need google-api-python-client and firebase_admin installed; this was not written down.
Audit commits changed nothing outside audit/, apart from a README link added at A0.
Key pattern search of the full git history: 0 matches.
Gaps in earlier stages: A4 is marked done, but 14 D3 files are still PARTIAL in COVERAGE.csv and
E-01 and E-05 are NOT CHECKED in TRACE.csv (both planned for A6).
