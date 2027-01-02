# C4: full read of state.py, gate.py, worker_pool.py, thread_registry.py (2243 lines)
Level: reading. F-219 to F-223 simulated (A5zs_checks.py, A5zs-results.txt; Linux, no network).
Callers were read only where a finding needed them; that is not their full read.
## New findings
F-219 unstarted worker stays counted (S3), F-220 receiver mark cleared early (S3), F-221 clock set back
stops refreshes, F-222 old latency during cooldown, F-223 import cycle, F-224 comments (all S4),
leads F-225, F-226.
## F-224 places
- gate.py GATE_TABLE: disk_io sensor lists queue depth; no code measures it.
- state.py _adjust_velocity comment: initialize_local_gates() "not the default"; it runs at every monitor start.
  Same for "nothing does by default" (module docstring) and "nothing acts on evaluate() output yet"
  (report_chunk_result).
- worker_pool.py submit docstring: existing callers ignore the result; sync_ops.py and apply_ops.py
  file dispatch use it.
- thread_registry.py unregister docstring: called if a worker loop dies; the pool does not (F-076).
- state.py sender-mark comment: a crash in a previous run; the mark is only in memory.
## Already recorded, seen again
F-004, F-008, F-011, F-019, F-024, F-028, F-037, F-067, F-076, F-079, F-080, F-081, F-083, F-086,
F-089, F-122, F-134, F-157.
## Observations (no new row)
- initialize_local_gates(force=True) empties and refills LOCAL_GATES; no product caller passes force.
- Path marks compare lower-case text; only Windows behaviour was considered.
## NOT CHECKED
Windows; real Drive or Firebase; project tests; how often the timing cases happen in real use.
