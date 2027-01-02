# C5: full read of fleet, lifecycle, logging and stop control (11 files, 1915 lines)
Level: reading. F-227 to F-236 simulated (A5zt_checks.py, A5zt-results.txt; Linux, fake Firebase).
Related tests (fleet, run state, drain wait, stop controller, lifecycle): 135 passed.
Callers were read only where a finding needed them; that is not their full read.
## New findings
F-227 to F-230 and F-233 (S3), F-231, F-232, F-234 to F-237 (S4), lead F-238 (S4).
## F-237 places (fleet_client.py)
- Cites threads.py:81; the start_monitor call is at threads.py:152.
- Cites throttle_monitor.py 288, 969, 974, 979; now 323, 1085, 1090, 1094.
- _refresh_clock_skew warns that cached skew is stale; _get_server_now_ms still uses it.
  Its docstring says False means no estimate at all; it also returns False when an old one exists.
## Already recorded, seen again
F-005, F-006, F-007, F-012, F-016, F-031, F-032, F-044, F-051, F-068, F-074, F-075, F-077,
F-086, F-122, F-156, F-180, F-186, F-203, F-217.
## Observations (no new row)
- The guard waits drain time + 15 s, then 20 s after the force flag; the flag is only read while draining.
  The later stop steps could in the worst case be longer. Not measured.
- shutdown_server reports success without waiting for the process to exit.
- write_file uses one temporary name and no lock; on Windows a replace can fail silently. Not tried.
## NOT CHECKED
Windows; real Drive or Firebase; long runs; how often the timing cases happen in real use.
