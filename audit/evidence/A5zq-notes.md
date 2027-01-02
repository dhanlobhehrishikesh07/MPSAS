# C2: full read of threads, watcher, catch_up, replay, pending, pending_resume, readiness
Level: reading. F-201 to F-208 and F-038 simulated (A5zq_checks.py, A5zq-results.txt; Linux, fake Firebase;
the thread-manager checks use a fake engine core). F-209 reading. F-210 and F-211 are leads (Windows not run).
Dependencies were read only where a finding needed them (run_state, infra_stream, parts of sync_ops,
inventory, stream_bridge); this does not count as their full read.
## New findings
F-201 file marked synced but never uploaded (S1), F-202 late project never opened (S2), F-203 watermark passes an
unscanned project (S1), F-204 old threads survive a restart (S3), F-205 names never sent (S2), F-206 folder
published without a journal entry (S3), F-207 pending file rewritten per file (S3), F-208 no listener retry (S3),
F-209 comments and log text (S4), F-210 Windows moved files (lead), F-211 Windows open probe (lead).
F-038: LEAD -> CONFIRMED.
## Already recorded, seen again
F-033, F-034, F-035, F-037, F-041, F-115, F-153, F-154, F-158.
## Observations (no new row)
- The stop-file, pending-file and run-state writes use temp file, fsync and replace.
- A run-state file that cannot be read gives no watermark, so files made while off are not scanned (as documented).
- A journal item that is not a dictionary would end replay with an error; not reproduced.
## NOT CHECKED
Real Firebase or Drive; Windows; project tests; how often the timing cases happen in real use.
