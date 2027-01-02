# C1: full read of reconciliation, journal, transfer, janitor, stream_bridge, indexed_store, inventory
Level: reading; F-197 to F-200 simulated (A5zp_checks.py, A5zp-results.txt; no Drive or Firebase).
## New findings
F-197 chunk events after a list snapshot (S2), F-198 record removed without Drive clean-up (S3),
F-199 FAILED records never cleaned (S3), F-200 partial record left behind (S4). F-046: note extended.
## Already recorded, seen again
F-035, F-036, F-037, F-038, F-039, F-041, F-045, F-046, F-047, F-066, F-081, F-155, F-160, F-164, F-166,
F-167, F-168, F-169.
## Observations (no new row)
- The stream_bridge module docstring says journal events are applied synchronously; they are queued.
- A device that has applied and replayed nothing publishes an empty prune floor and blocks pruning
  until it does (the effect is covered by R-004).
## NOT CHECKED
Real Firebase stream behaviour; Drive; Windows; project tests.
