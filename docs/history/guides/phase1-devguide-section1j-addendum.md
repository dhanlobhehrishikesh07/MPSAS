> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS — Phase 1 Developer Guide, Addendum**

**Section 1J — Outbound File-Level Dispatch Correction**

*Companion to MPSAS_Phase1_Developer_Guide.docx (Sections 1A–1H) and
MultiGate_Status_and_Roadmap.docx, Phase 1. Verified against MPSAS
v25.8F source (final_project/sync_engine/). This addendum does not
change Phase 1's scope or intent — it closes a gap left open by Section
1E, in the same spirit Section 1I closed a gap left open by Section 1F.*

0\. Why This Addendum Exists

The Phase 1 Completion Report (v25.8F) declared Phase 1 complete after
Section 1I closed a gap on the inbound side: 1F gated file-level
download dispatch but left the inner chunk-level dispatch on a raw,
hardcoded ThreadPoolExecutor. 1I fixed that.

An independent code audit — re-applying the same check ("is there still
a raw thread spawn one level away from the one we already fixed?") to
the outbound side, which nobody had done — found that Section 1E only
ever addressed dispatch inside \_upload_file_chunks() (the chunk level).
It never touched sync_create_file(), the function that calls
\_upload_file_chunks() in the first place. That function still spawns a
raw, unbounded threading.Thread per file, with zero pool, zero registry
entry, and zero gate.

This is structurally the same bug as the one 1I fixed — just on the
opposite side of the pipe: 1I found an ungated layer below an
already-gated layer (inbound); this addendum finds an ungated layer
above an already-gated layer (outbound).

1\. Confirmed From Source — Not From Prior Documentation

Every claim below was checked directly against the code in
MPSAS_v25_8F_Repackaged.zip, not against
MPSAS_Phase1_Developer_Guide.docx's or the Completion Report's own
account of what was done.

1.1 The bug, exactly as it appears today

File: sync_engine/sync_ops.py, function sync_create_file(), line 85:

> threading.Thread(  
> target=\_upload_file_chunks,  
> args=(project, file_uuid, local_path, total_chunks, meta, path_key),  
> daemon=True, name=f"Upload-{file_uuid\[:8\]}"  
> ).start()

This raw thread is spawned once per file, every time sync_create_file()
is called with at least one other device registered (the common case).
It is not tracked by ThreadRegistry (sync_engine/thread_registry.py),
not backed by an ElasticWorkerPool (sync_engine/worker_pool.py), and not
resized or limited by throttle_monitor.py's tick loop in any way.

1.2 What IS correctly gated (so this fix stays additive, not a rewrite)

Inside \_upload_file_chunks(), per-chunk dispatch already goes through
transfer_pool.submit() (sync_ops.py:284), selecting between
TRANSFER_SEMAPHORE and LARGE_PAYLOAD_SEMAPHORE via is_huge_payload() —
this part of Section 1E is correct and untouched by this addendum.

1.3 Why this was missed by every prior check

- MultiGate_Status_and_Roadmap.docx's own "Confirmed Broken or Missing"
  table originally flagged "Outbound dispatch (sync_ops.py:85) — Raw
  threading.Thread per file" as the core gap. That exact line was never
  revisited once Section 1E landed.

- The Developer Guide's Section 1E scope is written entirely in terms of
  \_upload_file_chunks()'s internals; sync_create_file() is never named.

- tests/test_sync_ops_section1e.py and tests/test_concurrency_fix.py
  both call \_upload_file_chunks() directly — neither test ever calls
  sync_create_file(), so the raw thread spawn is not exercised by either
  acceptance test.

- The Completion Report's independent verification pass (Section 3,
  "Independent verification for this report") scoped every check to
  apply_ops.py only — grep, AST-parsed imports, and the corruption-retry
  trace were all run against the inbound module. No equivalent pass was
  run against sync_ops.py.

2\. Section 1J — Scope

Roadmap step: closes the remainder of Phase 1, Step 2 ("replace
TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE's raw thread-per-file
spawns with persistent, resizable worker pools") — the file-level half
of that sentence was never actually done for the outbound path.

2.1 What changes

- New pool: SYNC_DISPATCH_POOL — a third, independent ElasticWorkerPool
  instance (state.py, alongside TRANSFER_SEMAPHORE /
  LARGE_PAYLOAD_SEMAPHORE). Kept separate rather than routed through
  TRANSFER_SEMAPHORE or LARGE_PAYLOAD_SEMAPHORE directly, for the same
  self-deadlock reason Section 1I gave for keeping DOWNLOAD_CHUNK_POOL
  separate from DOWNLOAD_POOL: every file-dispatch slot occupied by a
  file whose chunk work is queued behind the same pool can never free
  itself.

- Initial limit: reuse get_gate4_limit() as the proxy, matching the
  convention Section 1F used for DOWNLOAD_POOL's initial size — do not
  design a new target metric in this session.

- In sync_create_file(): replace the bare
  threading.Thread(target=\_upload_file_chunks, ...).start() call with
  SYNC_DISPATCH_POOL.submit(\_upload_file_chunks, project, file_uuid,
  local_path, total_chunks, meta, path_key).

- Preserve FIX 10's ownership rule exactly: \_upload_file_chunks() still
  owns clearing the path_key in-flight marker in its own try/finally
  once the upload completes — submit() being fire-and-forget does not
  change this, the same way it did not change the ready-event ordering
  guarantee in Section 1F.

- throttle_monitor.py: add a fifth resize call,
  resize_sync_dispatch_pool(get_gate4_limit()), alongside the four that
  already exist (transfer, large-payload, download, download-chunk).

2.2 What does not change

- Chunk-level dispatch inside \_upload_file_chunks()
  (transfer_pool.submit(), Section 1E) — untouched.

- Everything on the inbound side (DOWNLOAD_POOL, DOWNLOAD_CHUNK_POOL,
  Sections 1F/1I) — untouched.

- The sync\_\* / apply\_\* one-way-call rule from sync_ops.py's module
  docstring — this session adds no cross-calls between the two dispatch
  paths.

3\. Acceptance Check

- New test, e.g. test_sync_ops_section1j.py: fire N concurrent
  sync_create_file() calls (N greater than SYNC_DISPATCH_POOL's initial
  limit) against a temp directory of small files, and confirm the number
  of live "Upload-\*" threads never exceeds the pool's current_limit at
  any sampled instant — the outbound mirror of the test Section 1I added
  for DOWNLOAD_CHUNK_POOL.

- Confirm this new test FAILS against pre-1J code (unbounded thread
  count, scaling 1:1 with N) and PASSES against the fix — same
  before/after proof-of-concept discipline used for 1I.

- tests/test_sync_ops_section1e.py and tests/test_concurrency_fix.py
  still pass unmodified — 1J must not touch chunk-level behavior.

- A tick with a shrinking gate4 value visibly resizes all five pools
  now, without the tick loop's own 5-second cadence drifting (same check
  Section 1G originally specified for the first three pools).

- Grep confirms sync_ops.py has exactly two real dispatch points after
  this change: SYNC_DISPATCH_POOL.submit() (file level) and
  transfer_pool.submit() (chunk level) — no bare threading.Thread( call
  sites remain outside of comments describing the old, removed behavior.

4\. Updated Sequencing

|             |               |                                            |                                                                 |
|-------------|---------------|--------------------------------------------|-----------------------------------------------------------------|
| **Session** | **New files** | **Modified files**                         | **Depends on**                                                  |
| 1J          | —             | sync_ops.py, state.py, throttle_monitor.py | 1E (chunk-level pattern already proven), 1B (ElasticWorkerPool) |

1J does not depend on 1F/1I — the outbound and inbound gaps are
independent bugs in independent files that happened to share the same
root cause (a raw thread spawn left outside the pool boundary Phase 1
was supposed to establish).

5\. Next Action

**Begin Section 1J — route sync_create_file()'s dispatch through a new
SYNC_DISPATCH_POOL. Do not mark Phase 1 complete, and do not begin Phase
2, Step 5 (the proxy-vs-dedicated-Gate decision) until 1J's acceptance
check passes.**

Once 1J lands, re-issue the Completion Report's summary table with a
third row for the outbound file level — at that point, and only at that
point, is the claim "both dispatch paths are now genuinely gated, at
both levels" accurate for both directions, not just inbound.
