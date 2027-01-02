# A5 part 38: full read of throttle_monitor.py and calibration.py (comments, docstrings, log calls included)
Level: reading; F-188 to F-191 simulated (A5zm_checks.py, A5zm-results.txt; no Drive or Firebase).
## New findings
F-188 probe latency, F-189 idle breach warnings, F-190 wrong large-baseline warning, F-191 share cap at ceiling < 2.
## Already recorded, seen again
F-013, F-087, F-088, F-126, F-128, F-130, F-131, F-132, F-136, F-137, F-139, F-141.
## Comment observations (no new row)
- get_gate4_limit docstring still gives the pre-7B formula min(gate0..gate3, lease).
- The module docstring counts three and four pool resizes; _run_tick makes five.
- throttle_monitor and calibration comments cite old line numbers in threads.py and state.py (see F-122).
## NOT CHECKED
Real Drive latencies for the probe; how often free RAM is below about 125 MB; no project tests run.
## Still to read in full (11)
apply_ops.py, debug_logger.py, gui_stop_controller.py, indexed_store.py, inventory.py, janitor.py, journal.py,
reconciliation.py, stream_bridge.py, transfer.py, threads.py
