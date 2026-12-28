> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS — MultiGate Phase 1–3**

**TEST REQUIREMENTS & VERIFICATION CHECKLIST**

*Living document — re-issued and appended every time a test in this list
is run.*

**0. Document Control**

**Created: Tuesday, August 25, 2026 — 06:46 UTC / 12:16 IST.**

Purpose: single reconciled inventory of every test the MultiGate
roadmap, the Phase 1 Developer Guide, the Section 1J
Addendum/Subsections, and the 8-step completion audit have named as
required — software (already runnable today) and real-hardware (Phase 3,
not yet runnable). Each time any test in Section 2 or 3 below is
executed, this document should be re-issued with: (a) a new row in the
Revision Log, (b) updated Status / Last Run cells for the tests actually
exercised, (c) any new evidence file or log path referenced in the Notes
column.

Rule: a test's Status only changes on the basis of an actually-executed
run recorded in the Revision Log — never on the basis of a claim, a
prior document, or a comment in code. This mirrors the audit method used
to build this checklist.

**Revision Log**

| **Date / Time**                    | **Version** | **Updated By**                                                   | **What Changed**                                                                                                                                                                                                                        |
|------------------------------------|-------------|------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 2026-08-25 — 06:46 UTC / 12:16 IST | v1.0        | Claude (drafted from MultiGate roadmap docs + Dev Guide + audit) | Initial checklist created. Populated with all tests named across MultiGate_Status_and_Roadmap, MPSAS_Phase1_Developer_Guide, Section 1J docs, and the 8-step audit. No hardware tests executed yet — all Phase 3 rows start at NOT RUN. |
| — (fill in at run \#2)             |             |                                                                  |                                                                                                                                                                                                                                         |
| — (fill in at run \#3)             |             |                                                                  |                                                                                                                                                                                                                                         |
| — (fill in at run \#4)             |             |                                                                  |                                                                                                                                                                                                                                         |

**1. Status Legend**

- NOT RUN — never executed, no evidence exists yet.

- PASS — executed against the described environment; evidence recorded
  in Notes / linked log.

- FAIL — executed; did not meet the acceptance criterion. Must stay FAIL
  (not removed) until re-run and passing, per audit Step 6 (before/after
  evidence).

- PARTIAL — executed in a reduced/simulated environment (e.g.
  single-device) as a stand-in; does NOT satisfy a Phase-3 real-hardware
  requirement. Kept separate so a simulated pass can never be mistaken
  for the real-hardware pass it's a placeholder for.

- BLOCKED — cannot run yet because a dependency (e.g. a 2nd/3rd physical
  device) doesn't exist.

**2. Section A — Software-Level Tests (runnable today, no extra
hardware)**

These are the in-repo / CI tests covering Phase 1's dispatch-pool
substrate (1A–1J) and Section 1H's two new categories. All of these were
independently re-verified against live source and by manual before/after
reversion during the August 25, 2026 audit (see Revision Log row 1) —
they are software-only and do not require a 2nd/3rd device.

| **ID** | **Test Name**                                                           | **What It Verifies**                                                                                                     | **Env. Required**                                                                          | **Status**                                                                                                                                               | **Last Run** |
|--------|-------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------|--------------|
| A1     | thread_registry.py unit tests                                           | Register/unregister/list-active under real concurrent access (1A)                                                        | Single machine                                                                             | PASS                                                                                                                                                     | 2026-08-25   |
| A2     | worker_pool.py (ElasticWorkerPool) unit tests                           | Max concurrency never exceeds limit; resize up/down mid-flight; resize-to-1 never deadlocks (1B)                         | Single machine                                                                             | PASS                                                                                                                                                     | 2026-08-25   |
| A3     | test_pool_split_section5c_i.py                                          | TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE swapped to ElasticWorkerPool internals, external contract unchanged (1C/1D) | Single machine                                                                             | PASS (isolated) / FAIL when run inside full suite — see Section 4, Open Issue \#1                                                                        | 2026-08-25   |
| A4     | test_concurrency_fix.py + test_sync_ops_section1e.py                    | Outbound chunk-level dispatch cutover to pool-selected-by-is_huge_payload (1E)                                           | Single machine                                                                             | PASS                                                                                                                                                     | 2026-08-25   |
| A5     | test_apply_ops_section1f.py                                             | Inbound file-level DOWNLOAD_POOL cutover; ready-event-before-schedule ordering preserved (1F)                            | Single machine                                                                             | PASS — independently reproduced before/after by manual revert                                                                                            | 2026-08-25   |
| A6     | test_apply_ops_section1i.py                                             | Inbound chunk-level DOWNLOAD_CHUNK_POOL cutover (1I)                                                                     | Single machine                                                                             | PASS                                                                                                                                                     | 2026-08-25   |
| A7     | test_throttle_monitor_section1g.py                                      | Tick resizes TRANSFER/LARGE/DOWNLOAD pools without 5s cadence drift (1G)                                                 | Single machine                                                                             | PASS                                                                                                                                                     | 2026-08-25   |
| A8     | test_state_sync_dispatch_pool.py                                        | SYNC_DISPATCH_POOL resize contract: grow immediate, shrink absorbs, never to 0 (1J-1)                                    | Single machine                                                                             | PASS                                                                                                                                                     | 2026-08-25   |
| A9     | test_sync_ops_section1j.py                                              | Outbound FILE-level cutover to SYNC_DISPATCH_POOL.submit(); grep confirms no live threading.Thread( call site (1J-2)     | Single machine                                                                             | PASS — independently reproduced before/after by manual revert                                                                                            | 2026-08-25   |
| A10    | test_throttle_monitor_section1j3.py                                     | 5th resize call (SYNC_DISPATCH_POOL) wired into tick, no cadence drift (1J-3)                                            | Single machine                                                                             | PASS                                                                                                                                                     | 2026-08-25   |
| A11    | Combined 1J-4 run                                                       | A9 + A4 + A10 + grep ("exactly two dispatch points") in one combined run, all green                                      | Single machine                                                                             | PASS                                                                                                                                                     | 2026-08-25   |
| A12    | Resize-under-load (Section 1H, roadmap Step 4 new category)             | Pool resized while transfers are actively in flight — no dropped/duplicated work                                         | Single machine                                                                             | NOT RUN — not found as a dedicated test in current repo; only covered incidentally inside A2/A9. Needs its own explicit test.                            |              |
| A13    | Download-baseline (Section 1H, roadmap Step 4 new category)             | Inbound throughput/concurrency baseline captured now that DOWNLOAD_POOL exists (none existed pre-Phase-1)                | Single machine (baseline number itself is more meaningful on real hardware — see B-series) | NOT RUN — no baseline-capture test found in current repo.                                                                                                |              |
| A14    | Full 8-test protocol, combined single run (original suite, Step 4 / 1H) | Every one of the ORIGINAL 8 tests, re-run together against 1A–1J code, unchanged pass conditions                         | Single machine                                                                             | UNKNOWN — the original 8-test protocol's own test-by-test list is not present in any document provided to this checklist. See Section 4, Open Issue \#2. |              |

**3. Section B — Phase 3 Real-Hardware Tests (2nd/3rd physical device
required)**

None of the rows below can be marked PASS from this environment — they
require a 2nd/3rd real device on real network conditions, per the
roadmap's own Phase 3 scope. All start BLOCKED until that hardware
exists.

| **ID** | **Test Name**                                        | **What It Verifies**                                                                                                                   | **Env. Required**                                     | **Status** | **Last Run** |
|--------|------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------|------------|--------------|
| B1     | Test \#4 — Thundering herd                           | Fleet-wide burst: many devices creating/downloading simultaneously against shared fleet lease/quota                                    | 2–3 real devices, shared Firebase project             | BLOCKED    |              |
| B2     | Test \#5 — Fault injection                           | Network drop / partial failure mid-transfer; corruption-retry and quarantine paths under real failure, not simulated exceptions        | 2–3 real devices                                      | BLOCKED    |              |
| B3     | Test \#6 — Clock skew                                | Devices with deliberately offset system clocks; gsid/checkpoint ordering and fleet cooldown behavior under skew                        | 2–3 real devices, one clock-shifted                   | BLOCKED    |              |
| B4     | Test \#7 — Spec range (low-spec device)              | Full protocol run on constrained hardware (low CPU/disk/bandwidth) — does gate math + pool sizing degrade sanely                       | 1 low-spec real device                                | BLOCKED    |              |
| B5     | Test \#7 — Spec range (high-spec device)             | Same, on a high-spec device — confirms pools/gates scale up correctly, not just down                                                   | 1 high-spec real device                               | BLOCKED    |              |
| B6     | 7C-5 — Decrease-after-probe                          | Deliberately induce a real failure on the tick immediately following a headroom probe; code believed correct, never exercised          | 2–3 real devices, ability to induce failure on-demand | BLOCKED    |              |
| B7     | Download-side baseline capture (real)                | Real inbound throughput/concurrency numbers — this is the data Phase 2 Step 5's proxy-vs-dedicated-Gate decision explicitly depends on | 2–3 real devices                                      | BLOCKED    |              |
| B8     | Full combined 8-test end-to-end pass (real hardware) | All original 8 tests + A12/A13 + B1–B7, one single combined pass — roadmap Phase 3 item 8; "never done yet as a single pass"           | 2–3 real devices, full run                            | BLOCKED    |              |

**4. Open Issues Surfaced by the Audit (must be resolved before Section
A/B can be called complete)**

**Issue \#1 — test_pool_split_section5c_i.py is order-dependent.**

Passes 18/18 when run alone; 3 of the 18 fail when run as part of the
full pytest suite (test_derive_large_pool_target\_\* assertions).
Confirmed reproducible on two consecutive full-suite runs on 2026-08-25.
Root cause not yet isolated — looks like shared global gate state
(state.LOCAL_GATES) leaking across test files rather than a
dispatch-pool bug. Not part of Phase 1's dispatch gap; tracked here so
it isn't lost.

**Issue \#2 — the "original 8-test protocol" referenced throughout
(roadmap Step 4, Section 1H, Phase 3 item 8) is never enumerated
test-by-test in any document supplied to this checklist.**

Rows A1–A11 above are the Phase-1-specific tests that ARE fully
specified and were verified directly against source on 2026-08-25. Row
A14 (the full original 8-test protocol) can't be marked PASS, FAIL, or
even NOT RUN with confidence, because this checklist has no source
document listing what the 8 original tests actually check. Locate that
source list (an earlier changelog / test plan) and add it as Rows
A14a–A14h before the next revision of this document.

**Issue \#3 — A12 (resize-under-load) and A13 (download-baseline) are
named as deliverables of Section 1H / roadmap Step 4 but no dedicated
test file implementing either was found in the current repo.**

Both need to be written before Section A can be called fully closed,
even before any hardware is involved.

**5. How To Use This Document Going Forward**

- Before each test run: copy this file forward, bump the version in the
  new Revision Log row.

- After each test run: update only the Status / Last Run cells for the
  tests actually executed that session — leave every other row
  untouched.

- Never change a Status cell without a corresponding Revision Log entry
  naming the date/time and what evidence (log, output, screenshot) backs
  the change.

- A row may move from BLOCKED to NOT RUN once its hardware dependency
  exists, even before it's actually run — but it may only move to
  PASS/FAIL/PARTIAL after an actual execution.

- Section 4's Open Issues stay in the document, struck through (not
  deleted) once resolved, with the resolving revision-log entry
  referenced — so the document keeps a record of what was found, not
  just what's currently true.
