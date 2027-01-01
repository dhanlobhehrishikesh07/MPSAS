# A5 part 33: throttling statements and warnings in the function diagrams; first Word and PDF files (level: reading)
## Method
Files: visual-master.drawio, visual-master.svg and the three archived VISUAL_MASTER drawio files. Their 716 distinct
box texts were all read. The 179 boxes with a warning sign and the throttling boxes were checked against the code
(functions read with comments and docstrings removed; points that depend on a log line or on indentation were checked
in the source). The 193 throttling-related arrows of the current drawing were checked; the older versions add only
4 arrows (icl_loader dispatch), none about throttling. Scripts: A5zh_checks.py (A5zh-results.txt).
One warning (stop_monitor clears the thread reference after a timeout) looked wrong in the stripped code and is TRUE in
the source; it is not listed.
## Wrong behaviour statements (F-183), box numbers are those of A5zh_checks.py
- #142 derive_large_payload_baseline: output is not the bottleneck median; it is derive_floor(), at most half of it.
- #134 _sample_bandwidth_baseline: the four outputs are listed in the wrong order.
- #204 _merge_projects_event: a deep update is not dropped when the top entry is missing; the entry is created.
- #250 _flush_checkpoint: a failure does not delay the next flush; the next set_checkpoint() tries again.
- #261 run_reconciliation: the 500 cap does not span cycles; later entries are not reached (F-167).
- #262 replay_journal: the checkpoint IS read as a skip gate here (gsid > checkpoint; see F-037).
- #269 initialize_local_gates: no first-call race; the whole check is inside the lock.
- #343 _sha256: a read failure returns the digest of the part read, not the empty-input digest (F-066).
- #360 submit: returns True/False and refuses work when closed; the box says it returns nothing.
- Says "silent"/"silently" although a message is logged: #125, #150, #169, #187, #222, #248, #263, #284, #342.
- Says "bare except" although Exception is caught and logged: #134, #202.
- #87 and #267 (SYNC_DISPATCH_POOL) are already F-176.
## Wrong or missing arrows (F-184)
Wrong: resize_transfer_semaphore to get_gate4_limit (the caller _run_tick reads it); _monitor_loop to _set_gate4_limit;
_derive_large_payload_pool_target to current_limit; three arrows making tests/test_fleet_section3.py the reader of
_current_lanes, _current_large_lanes and _value; "FLEET_POOL_KEY used across fleet_client.py" (only threads.py passes
it); worker _run to set_status (never called); main sync loop to _adjust_velocity (only apply_ops calls it); the upload
_dispatch_chunk calling submit(). Stale label: "shutdown sentinel" (there is none).
Missing: upload chunks submitted to TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE; _run_tick to write_heartbeat,
reclaim_stale_leases and resize_sync_dispatch_pool.
## Box headings and global state
91 function boxes list parameters that differ from the code (F-181; list in the results file; order-only cases and
omitted project/service arguments included). 20 global-state boxes name a constant or variable under a file or name
where it is not defined at module level, including breach counters that are local variables (F-182: #49, 50, 52, 53,
59, 60, 61, 70, 71, 72, 73, 79, 80, 81, 83, 96, 98, 99, 100, 107). #112, 641, 644 in the script output are artefacts.
## Not verifiable by reading
Opinions and design cautions ("easy to break", "load-bearing", "highest complexity") and platform behaviour
(Windows open probe, CPython Semaphore._value, case-sensitive paths). #201/#239 "must not re-acquire the lock": the
lock is an RLock, so this is a design rule, not a deadlock. #242 "misses late-joining servers": can be read two ways.
Arrows not about throttling (437) were read in part 32 and not checked against code (D-009 does not require it).
## Word and PDF (D-007, read in full: body, tables, metadata, footnotes, comments; no images, no tracked or hidden text)
5C-i closure checklist, Section 1J addendum, Section 1J subsections, Throttling developer reference (docx), Status and
roadmap (docx and PDF: same content, no images or attachments), Certificate of audit completion (PDF).
- The reference repeats the F-120 claim (Gate 3 fed by 429/503; two pools only). Historic for the pools.
- The roadmap says the gating maths is "live and correct"; F-003, F-004 and F-017 show otherwise (F-185).
- The certificate's claims are already covered by F-125 and F-170.
- The 1J guides describe the old raw thread as current (historic); the tests they plan exist.
