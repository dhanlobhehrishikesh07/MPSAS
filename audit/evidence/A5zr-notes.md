# C3: full read of sync_ops, drive_client, firebase_client, config, utils, transfer_control, infra_stream
Level: reading. F-212 to F-214 simulated (A5zr_checks.py, A5zr-results.txt; Linux, real Google client
libraries, no network, fake Drive and Firebase). F-215 reading. F-216 to F-218 are leads.
infra_stream.py was displayed in full during C2, in the same chat, and is unchanged since.
Dependencies were read only where a finding needed them (pools, lifecycle); that is not their full read.
## New findings
F-212 delete during upload is published (S2), F-213 chunks left on Drive (S3), F-214 token file race (S3),
F-215 docstrings (S4), leads F-216 connection per chunk, F-217 stall guard, F-218 project list.
F-086: note extended to the upload side.
## Already recorded, seen again
F-014, F-021, F-026, F-043, F-066, F-067, F-068, F-069, F-070, F-071, F-072, F-073, F-078, F-082, F-099,
F-135, F-138, F-142, F-159, F-162, F-179, F-201, F-208.
## Observations (no new row)
- Building a Drive client from a valid cached token took 1.8 ms here, so that alone is not a throughput cost.
- A presence event for a field below a device name would be read as a device name; no code writing such a
  field was found.
## NOT CHECKED
Real Drive or Firebase; Windows; project tests; how often the timing cases happen in real use.
