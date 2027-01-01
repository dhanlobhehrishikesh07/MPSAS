# A5 part 35: three hardware checklists, 5C and 5B-ii guides, Full Audit report (level: reading)
## Method
All text, tables and metadata (A5zh_docx.py); no tracked or hidden text, comments or drawings.
## Finding
- F-186: checked in current code. fleet_client.py lines 89-93 still describe a per-sync-project pool;
  threads.py passes core.FLEET_POOL_KEY (config.py line 44) to start_monitor.
## Observations (no new finding)
- FILLED checklist (v25.7C): 0 of 103 chunks of a 1 GB file uploaded while it was still open for writing.
  A readiness gate exists now (sync_engine/readiness.py); its remaining weakness is F-153.
- LATEST checklist (v25.7F) reports 51,750 and 43,671 files/hour for small-file bursts, and about 32,200 with
  large transfers running. Documents' claims; A6 must measure the current build.
- LATEST checklist leaves open: tests 4-8 (need more devices) and "failure right after a probe still lowers
  the limit" (7C-5). Input for A6.
- "Every completed file has a different checksum" (LATEST) does not by itself show that content matches the source.
## NOT CHECKED
The documents' numbers against their logs (not in the repository); no project tests or experiments run.
