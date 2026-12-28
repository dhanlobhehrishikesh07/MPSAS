> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS — Phase 1 Developer Guide, Section 1J**

**Outbound File-Level Dispatch Correction — Session-Sized Work
Breakdown**

*Companion to MPSAS_Phase1_DevGuide_Section1J_Addendum.docx (the WHAT /
WHY), MPSAS_Phase1_Developer_Guide.docx (Sections 1A–1H, the pattern
this guide follows), and MultiGate_Status_and_Roadmap.docx. Verified
against MPSAS v25.8F source (final_project/sync_engine/).*

0\. Purpose of This Guide

The Section 1J Addendum defines **WHAT** 1J must do: route
**sync_create_file()**'s per-file dispatch through a new
**SYNC_DISPATCH_POOL**, closing the outbound file-level gap Section 1E
never covered.

This guide answers **HOW** — the same way
MPSAS_Phase1_Developer_Guide.docx split Phase 1 into 1A–1H. 1J is a
smaller unit of work than the original Phase 1 (3 files, not 6; one new
pool, not a new substrate), so it splits into **4 subsections** instead
of 8. Same rule applies:

**Do not start subsection N+1 until subsection N's Acceptance Check
passes. Each subsection's exit state is the next subsection's starting
assumption.**

1\. Why This Split, Specifically

1J touches exactly three files, per the Addendum's own sequencing table.
Each has a different risk profile:

| **File**                        | **Change**                                             | **Risk if rushed**                                                                        |
|---------------------------------|--------------------------------------------------------|-------------------------------------------------------------------------------------------|
| sync_engine/state.py            | Add a third ElasticWorkerPool instance + its resize fn | Medium — shared L1 state, many importers, but purely additive                             |
| sync_engine/sync_ops.py         | Replace the raw threading.Thread(...) call at line 85  | High — this is the actual upload dispatch path; a mistake here breaks every outbound sync |
| sync_engine/throttle_monitor.py | Add a fifth resize\_\*() call to the 5s tick           | Medium — tick loop must never stall or drift                                              |

Doing all three in one pass means editing the riskiest file
(sync_ops.py) before the pool it depends on has been independently
proven — exactly the mistake 1C/1D existing before 1E was designed to
avoid. Splitting keeps that same discipline: build and prove the pool
first, cut over dispatch second, wire the tick third, verify last.

2\. The 4 Subsections

1J-1 builds new, additive code — nothing calls it yet. 1J-2 is where
dispatch behavior actually changes — the one high-risk session. 1J-3
closes the resize loop. 1J-4 proves all three together and re-confirms
nothing else moved.

Subsection 1J-1 — Build SYNC_DISPATCH_POOL (state.py)

**Roadmap step:** Addendum §2.1, pool half. Touches state.py only —
additive, alongside TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE.

**Scope:**

- Instantiate SYNC_DISPATCH_POOL =
  ElasticWorkerPool("SYNC_DISPATCH_POOL", \<initial\>) using the same
  ElasticWorkerPool class 1B already built (no new substrate work).

- Initial limit: get_gate4_limit() — reuse as-is, the same proxy
  convention 1F used for DOWNLOAD_POOL. Do not design a new target
  metric in this subsection.

- Add resize_sync_dispatch_pool(new_limit) mirroring
  resize_transfer_semaphore() / resize_large_payload_semaphore()'s exact
  shape: grow immediate, shrink absorbs in background, never resizes to
  0, module-level lock guarding a \_current_sync_dispatch_lanes counter.

- Do not import or reference sync_ops.py from state.py — the dependency
  direction stays one-way, same as the existing two pools.

**Explicitly out of scope:**

- Editing sync_ops.py or throttle_monitor.py — neither is touched in
  this subsection.

**Acceptance check:**

- New unit test (e.g. tests/test_state_sync_dispatch_pool.py): resize
  up/down mid-flight, confirm no deadlock, no permit leak, never resizes
  to 0 — same shape as 1B's own worker_pool tests, applied to this
  instance.

- resize_sync_dispatch_pool() returns the new lane count and is safe to
  call before any file dispatch has ever happened (pool exists at import
  time, unused).

- Existing tests (test_pool_split_section5c_i.py, test_worker_pool.py,
  test_thread_registry.py) still pass unmodified — this subsection adds
  a sibling, it does not touch the existing two pools' code paths.

Subsection 1J-2 — Dispatch cutover (sync_ops.py)

**Roadmap step:** Addendum §2.1, cutover half. This is the one
subsection that changes real dispatch behavior — treat it with the same
care 1E and 1F got.

**Depends on:** 1J-1 landed and its acceptance check passed.

**Scope:**

- In sync_create_file(), replace the bare
  threading.Thread(target=\_upload_file_chunks, args=(...), daemon=True,
  name=f"Upload-{file_uuid\[:8\]}").start() (line 85) with
  SYNC_DISPATCH_POOL.submit(\_upload_file_chunks, project, file_uuid,
  local_path, total_chunks, meta, path_key).

- Preserve FIX 10's ownership rule exactly: \_upload_file_chunks() still
  clears the path_key in-flight marker in its own try/finally on
  completion — submit() being fire-and-forget does not change who owns
  that.

- Do not touch \_upload_file_chunks() itself or its internal
  transfer_pool.submit() call (sync_ops.py:284) — that is Section 1E's
  chunk-level fix and stays untouched.

- Import SYNC_DISPATCH_POOL from state.py at the top of sync_ops.py,
  next to the existing TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE
  imports.

**Explicitly out of scope:**

- throttle_monitor.py — the pool is live and gating, just not yet
  resized by the tick loop. That is 1J-3.

- Any change to the chunk-level retry, backoff, or 50%-failure-abort
  logic inside \_upload_file_chunks().

**Acceptance check:**

- tests/test_sync_ops_section1e.py and tests/test_concurrency_fix.py
  pass unmodified — confirms chunk-level behavior is untouched.

- Manual/log check: a single-file and a multi-file sync both still
  complete and report the same disk_io/bandwidth sample shape as before
  the change.

- Grep sync_ops.py: the literal string "threading.Thread(" no longer
  appears as a live call site (comments describing the old behavior are
  fine).

Subsection 1J-3 — Tick-loop resize hook (throttle_monitor.py)

**Roadmap step:** Addendum §2.1, final bullet — the fifth resize\_\*()
call.

**Depends on:** 1J-1 and 1J-2 both landed — resize_sync_dispatch_pool()
must exist and the pool must already be in the dispatch path before
wiring the tick to it.

**Scope:**

- Add resize_sync_dispatch_pool(get_gate4_limit()) to the tick-end
  block, alongside the four existing calls (resize_transfer_semaphore,
  resize_large_payload_semaphore, apply_ops.resize_download_pool,
  apply_ops.resize_download_chunk_pool).

- Use the same get_gate4_limit() proxy — do not design a dedicated
  outbound-file-level target in this subsection; that decision is Phase
  2, Step 5, out of scope for 1J entirely.

- Confirm the new call cannot stall the tick: same
  background-absorb-on-shrink pattern as the other four, not a blocking
  call on the monitor thread.

**Acceptance check:**

- A tick with a shrinking gate4 value visibly resizes all five pools
  now, without the tick loop's own 5-second cadence drifting — the same
  check Section 1G specified for the first three pools.

- tests/test_throttle_monitor_section1g.py and other existing
  throttle_monitor tests pass unmodified.

Subsection 1J-4 — Acceptance test + full verification

**Roadmap step:** Addendum §3 in full — this subsection is where 1J's
own acceptance check (as written in the Addendum) is actually executed
and proven, across all three files together.

**Depends on:** 1J-1, 1J-2, 1J-3 all landed.

**Scope:**

- New test, tests/test_sync_ops_section1j.py: fire N concurrent
  sync_create_file() calls (N greater than SYNC_DISPATCH_POOL's initial
  limit) against a temp directory of small files; confirm live
  "Upload-\*" threads never exceed the pool's current_limit at any
  sampled instant.

- Confirm this test FAILS if pointed at a pre-1J checkout (unbounded
  thread count, 1:1 with N) and PASSES against the 1J-1..3 code — the
  same before/after proof-of-concept discipline 1I used.

- Re-run tests/test_sync_ops_section1e.py and
  tests/test_concurrency_fix.py one more time, together with the new
  test, in a single combined run (not just the per-subsection spot
  checks already done in 1J-2).

- Grep sync_ops.py: exactly two real dispatch points remain —
  SYNC_DISPATCH_POOL.submit() (file level) and transfer_pool.submit()
  (chunk level). No bare threading.Thread( call sites outside comments.

**Acceptance check (= 1J is done):**

- All of the above pass in one combined run.

- Only then: re-issue the Completion Report's summary table with a third
  row for the outbound file level, per the Addendum's closing
  instruction.

3\. Sequencing at a Glance

| **Subsection** | **New files**                          | **Modified files**  | **Depends on**         |
|----------------|----------------------------------------|---------------------|------------------------|
| 1J-1           | tests/test_state_sync_dispatch_pool.py | state.py            | 1B (ElasticWorkerPool) |
| 1J-2           | —                                      | sync_ops.py         | 1J-1                   |
| 1J-3           | —                                      | throttle_monitor.py | 1J-1, 1J-2             |
| 1J-4           | tests/test_sync_ops_section1j.py       | —                   | 1J-1, 1J-2, 1J-3       |

4\. What Does Not Change Across Any of These Subsections

- Chunk-level dispatch inside \_upload_file_chunks()
  (transfer_pool.submit(), Section 1E) — never touched by 1J-1..4.

- Everything on the inbound side (DOWNLOAD_POOL, DOWNLOAD_CHUNK_POOL,
  Sections 1F/1I) — untouched.

- The sync\_\* / apply\_\* one-way-call rule from sync_ops.py's module
  docstring — no subsection adds a cross-call between the two dispatch
  paths.

- The three real AIMD gates and calibration.py — 1J only changes what
  consumes gate output, same as the rest of Phase 1.

5\. Next Action

**Begin Subsection 1J-1 — build SYNC_DISPATCH_POOL in state.py. Do not
begin 1J-2 until 1J-1's pool-level test passes standalone.**
