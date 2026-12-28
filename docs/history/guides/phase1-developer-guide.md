> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS — Phase 1 Developer Guide**

**Closing the Concurrency-Dispatch Gap — Session-Sized Work Breakdown**

*Companion to MultiGate_Status_and_Roadmap.docx, Phase 1 (Steps 1–4).
Verified against MPSAS v25.7F source (final_project/sync_engine/).*

0\. Purpose of This Guide

MultiGate_Status_and_Roadmap.docx defines WHAT Phase 1 must do: close
the concurrency-dispatch gap by replacing raw thread-per-file spawns
with a persistent, resizable worker pool, on both the outbound
(sync_ops.py) and inbound (apply_ops.py) sides.

This guide answers a different question — HOW to execute Phase 1 as a
series of independently completable sessions, each scoped to fit
comfortably within a single Claude working session (one focused diff,
one or two files, one clear pass/fail check). It does not change Phase
1's scope, order, or intent — it only subdivides Step 1–4 of the roadmap
into 8 sections (1A–1H) with hard boundaries.

**Rule for every section below: do not start section N+1 until section
N's Acceptance Check passes. Each section's exit state is the next
section's starting assumption.**

1\. Why This Split, Specifically

The four files Phase 1 touches are not the same size or risk level:

| **File**                        | **Lines** | **Role in Phase 1**                                                  | **Risk if rushed**                          |
|---------------------------------|-----------|----------------------------------------------------------------------|---------------------------------------------|
| sync_engine/thread_registry.py  | new       | Substrate — tracks live worker handles                               | Low (new, isolated)                         |
| sync_engine/worker_pool.py      | new       | ElasticWorkerPool — resizable pool built on the registry             | Medium (concurrency primitive)              |
| sync_engine/state.py            | 836       | Owns TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE + their resize fns | High (shared L1 state, many importers)      |
| sync_engine/sync_ops.py         | 463       | Outbound dispatch — per-chunk ThreadPoolExecutor(max_workers=5)      | High (upload correctness)                   |
| sync_engine/apply_ops.py        | 803       | Inbound dispatch — fully unbounded threading.Thread per file         | Highest (currently zero gate; largest file) |
| sync_engine/throttle_monitor.py | 989       | Calls resize\_\*() once per 5s tick                                  | Medium (tick loop must never stall)         |

Trying to do "Phase 1" as one pass means holding all six files'
interactions in view at once — that's where quality drops. Splitting
along existing seams (new substrate → pool → state.py rewiring → each
dispatch site → the tick hook → tests) means each session touches at
most two files, with the interface between them already frozen by the
prior session.

2\. The 8 Sections

Sections 1A–1B build new, standalone code with no behavior change yet
(nothing calls them). Sections 1C–1F are where dispatch behavior
actually changes, one call site at a time. Sections 1G–1H close the
loop.

Section 1A — Build sync_engine/thread_registry.py

Roadmap step: Step 1. New file only — nothing else is touched or
imported yet.

**Scope:**

- Design a registry keyed by a worker/handle id, storing at minimum:
  thread object, pool name, start time, and a status
  (running/done/failed).

- Register / unregister / list-active / count-active operations, all
  lock-protected (this file is Layer 1, same tier as state.py).

- No dependency on TRANSFER_SEMAPHORE, LARGE_PAYLOAD_SEMAPHORE, or any
  existing pool — this is pure bookkeeping.

**Acceptance check:**

- New unit test file (e.g. tests/test_thread_registry.py) exercising
  register/unregister/list under concurrent access (a handful of real
  threads, not mocks) — passes standalone, no other module changed.

**Explicitly out of scope for this section:**

Resizing, submitting work, or touching sync_ops.py / apply_ops.py.

Section 1B — Build sync_engine/worker_pool.py (ElasticWorkerPool)

Roadmap step: Step 2 (substrate half). New file, depends only on 1A's
thread_registry.py.

**Scope:**

- ElasticWorkerPool class: fixed-shape API the rest of Phase 1 will
  standardize on — submit(fn, \*args), resize(new_limit), current_limit,
  active_count.

- Internally: persistent pool of long-lived workers (not a fresh
  ThreadPoolExecutor per call), registering each worker with
  thread_registry.py from 1A.

- Grow/shrink semantics should mirror resize_transfer_semaphore()'s
  existing contract (state.py) — grow is immediate, shrink absorbs in
  the background, never resizes to 0.

- No wiring into sync_ops.py, apply_ops.py, or state.py yet — test it in
  isolation with a synthetic workload function.

**Acceptance check:**

- Unit tests: submit N units of work at limit=k, confirm max concurrency
  never exceeds k; resize up/down mid-flight and confirm no deadlock and
  no permit leak; resize to 1 confirms full serialization, never blocks
  permanently.

Section 1C — Wire ElasticWorkerPool behind TRANSFER_SEMAPHORE (state.py,
small pool)

Roadmap step: Step 2 (outbound side, small-pool half). Touches state.py
only.

**Scope:**

- Replace the TRANSFER_SEMAPHORE threading.Semaphore internals with an
  ElasticWorkerPool instance from 1B, but KEEP
  resize_transfer_semaphore(new_limit) as the external function name and
  signature — throttle_monitor.py's call site does not change in this
  section.

- Decide and document whether TRANSFER_SEMAPHORE itself is kept as a
  compatibility shim or removed outright once sync_ops.py (Section 1E)
  stops needing \`with TRANSFER_SEMAPHORE:\`.

**Acceptance check:**

- Existing state.py-level behavior is unchanged from the outside:
  resize_transfer_semaphore() still returns the new lane count, still
  never resizes below 1.

- tests/test_pool_split_section5c_i.py (existing) still passes
  unmodified — this section must not break 5C‑i's existing contract.

**Why this comes before sync_ops.py:**

sync_ops.py should be edited once, against a pool interface that's
already correct — not edited twice because state.py changed underneath
it mid-stream.

Section 1D — Wire ElasticWorkerPool behind LARGE_PAYLOAD_SEMAPHORE
(state.py, large pool)

Roadmap step: Step 2 (outbound side, large-payload half). Touches
state.py only — same file as 1C, done as a separate pass because it is a
second, independently-locked pool (\_large_lane_lock, its own background
shrink thread) and mixing both swaps into one session risks conflating
the two pools' bugs.

**Scope:**

- Same treatment as 1C, applied to LARGE_PAYLOAD_SEMAPHORE /
  resize_large_payload_semaphore() — keep the external signature, swap
  the internals to a second ElasticWorkerPool instance (initial limit 1,
  per existing 'never start optimistic' rule).

**Acceptance check:**

- resize_large_payload_semaphore() contract unchanged externally; starts
  at 1 permit; existing large-payload tests still pass.

Section 1E — Outbound dispatch cutover (sync_ops.py)

Roadmap step: Step 2 (the actual dispatch-layer fix). This is the first
session that changes real dispatch behavior.

**Scope:**

- In \_upload_file_chunks(): replace \`with transfer_pool:\` + the
  inline \`ThreadPoolExecutor(max_workers=5)\` block with calls into the
  ElasticWorkerPool selected by is_huge_payload() (from 1C/1D).

- Preserve every existing behavior around it exactly: the
  disk_io/bandwidth reporting split (report_chunk_result calls), the
  retry-with-backoff read path, the 50%-failure abort threshold, and the
  chunk_payload assembly — only the concurrency mechanism changes, not
  the per-chunk logic.

**Acceptance check:**

- tests/test_concurrency_fix.py and tests/test_pool_split_section5c_i.py
  pass unmodified.

- Manual/log check: a multi-chunk upload still reports one disk_io and
  one bandwidth sample per chunk, in the same shape as before.

**Explicitly out of scope:**

apply_ops.py is not touched in this section, even though it has the more
urgent bug — 1E proves the pattern once on the side that already has a
gate, before 1F reuses it on the side that has none.

Section 1F — Inbound download_pool (apply_ops.py)

Roadmap step: Step 3 — "the more urgent half." Largest and highest-risk
single file in Phase 1 (803 lines); treat as its own dedicated session
and do not combine with 1E or 1G.

**Scope:**

- Add a new ElasticWorkerPool instance (module-level, e.g. in state.py
  or apply_ops.py's own module — decide and document which, matching the
  L1-ownership convention noted in state.py's own docstring).

- Initial size: get_gate4_limit() (throttle_monitor.py) used as a rough
  proxy, per the roadmap's explicit instruction — this is a placeholder
  proxy, not the dedicated inbound gate Phase 2 will design.

- In \_apply_create_file_body(): replace the bare
  \`threading.Thread(target=\_download_file_chunks, ...).start()\` with
  a submit() through the new pool.

- Preserve the existing ready-event ordering guarantee:
  get_or_create_ready_event(file_uuid) must still run BEFORE the
  download work is scheduled, exactly as the current code's comment
  requires (Surgery 1 fix) — a pool queueing delay must not reopen that
  race.

- Leave the corruption-retry path
  (\_quarantine_and_retry_corrupted_file) and its \_APPLYING_UUIDS guard
  ownership untouched in logic — only the initial dispatch call changes.

**Acceptance check:**

- tests/test_apply_ops_section6c.py passes unmodified.

- New minimal test: fire more concurrent inbound creates than the pool's
  initial limit and confirm active concurrent downloads never exceed
  that limit (this is the test that did not exist before Phase 1 —
  today's code has no ceiling to test against).

Section 1G — Tick-loop resize hook (throttle_monitor.py)

Roadmap step: closes Step 3's "size initial value off get_gate4_limit()"
into an ongoing resize, not just a one-time proxy at startup.

**Scope:**

- Add one resize call for the new download_pool alongside the existing
  two: \`resize_transfer_semaphore(get_gate4_limit())\` and
  \`resize_large_payload_semaphore(large_target)\` near
  throttle_monitor.py's tick-end block (module lines ~955–962 in the
  current source).

- Use the same get_gate4_limit() proxy the roadmap specifies for now —
  do not design a real inbound-specific target in this section; that is
  Phase 2, Step 5, out of scope here.

- Confirm this resize call cannot stall the tick: same
  background-absorb-on-shrink pattern as the other two, not a blocking
  call on the monitor thread.

**Acceptance check:**

- A tick with a shrinking gate4 value visibly resizes all three pools
  without the tick loop's own timing (5s cadence) drifting.

Section 1H — Re-run + extend the 8-test protocol

Roadmap step: Step 4.

**Scope:**

- Re-run the existing 8-test suite end-to-end (unchanged pass
  conditions) against the Section 1A–1G code, not just the individual
  unit tests each prior section already checked in isolation.

- Add the two new test categories the roadmap names explicitly:
  resize-under-load (pool resized while transfers are in flight) and
  download-baseline (inbound throughput/concurrency with the new
  download_pool, since none existed before).

**Acceptance check:**

- Full 8-test pass, plus both new tests, in one combined run — this is
  what unblocks Phase 2 (dedicated inbound gate) and Phase 3 (real
  hardware verification).

3\. Sequencing at a Glance

| **Session** | **New files**      | **Modified files**    | **Depends on**                                  |
|-------------|--------------------|-----------------------|-------------------------------------------------|
| 1A          | thread_registry.py | —                     | —                                               |
| 1B          | worker_pool.py     | —                     | 1A                                              |
| 1C          | —                  | state.py (small pool) | 1B                                              |
| 1D          | —                  | state.py (large pool) | 1B                                              |
| 1E          | —                  | sync_ops.py           | 1C, 1D                                          |
| 1F          | —                  | apply_ops.py          | 1B (+ get_gate4_limit from throttle_monitor.py) |
| 1G          | —                  | throttle_monitor.py   | 1F                                              |
| 1H          | new test file(s)   | —                     | 1A–1G                                           |

1C and 1D can be done in either order relative to each other (both
depend only on 1B), but both must land before 1E. 1F depends only on 1B
directly — it does not require 1C/1D/1E to be done first, since it's a
separate pool instance — but the roadmap's stated order (outbound before
inbound, "so the pattern is proven once") means 1F should still be
attempted after 1E in practice, not before.

4\. What Does Not Change Across Any Of These Sessions

- The three real AIMD gates (admission, bandwidth, disk_io) and
  calibration.py — Phase 1 is entirely about what CONSUMES gate output,
  not the gates themselves.

- GateSpec / GATE_TABLE (gate.py) — untouched; that's Phase 4, item 11.

- Fleet lease/cooldown/heartbeat logic — untouched.

- The sync\_\* / apply\_\* one-way-call rule described in sync_ops.py's
  own module docstring — no session in this guide should add a call from
  either dispatch path into the other.

5\. Next Action

**Begin Section 1A — build sync_engine/thread_registry.py.**

Do not begin 1B until 1A's registry test passes standalone.
