# A5 part 39: full read of apply_ops.py (comments, docstrings, log calls included)
Level: reading; F-192 to F-196 simulated (A5zn_checks.py, A5zn-results.txt; no Drive or Firebase).
## New findings
F-192 delete during download (S2), F-193 pending entry lost on refused retry, F-194 deleted transfer node,
F-195 longer staging file reused, F-196 folder copy (all S4). F-085: note extended.
## Already recorded, seen again
F-020, F-022, F-029, F-083, F-084, F-085, F-086, F-090, F-091, F-092, F-143, F-166.
## Comment observations (no new row)
- The _apply_create_file docstring says the real path is marked before any byte is written; since v25.7E the
  staging path is marked and the real path only around the rename.
- The F-166 path rule means the "could not resolve local path" branch does not catch a missing parent folder.
## NOT CHECKED
Two real devices; Windows (rename onto an open file); no project tests run.
## Still to read in full (10)
debug_logger.py, gui_stop_controller.py, indexed_store.py, inventory.py, janitor.py, journal.py,
reconciliation.py, stream_bridge.py, transfer.py, threads.py
