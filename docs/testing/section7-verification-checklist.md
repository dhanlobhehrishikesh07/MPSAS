MPSAS — Real-Hardware Verification Checklist

*Section 7 (7A + 7B + 7C) combined checkpoint — closes Section 5C / 6 /
7*

**COMPLETED — Run of 2026-07-18 (small file burst test, huge
single-payload test, large file burst test). Results below are
re-verified against sender + receiver debug logs and source code, not
log text taken at face value.**

Current code version: v25.7C \| VERSION file: 25.6C (not yet bumped) \|
Status: hardware-verified, ONE FAIL outstanding (Test \#2) — see §3 and
§9.

1\. Where we are

Code is complete and in-process tests pass through v25.7C (114/114
across the full regression suite, including 8/8 new 7C tests). This run
is the first combined real-hardware pass since v25.6C shipped, covering
7A+7B+7C together per the guide's rule.

**Outcome of this pass: small-file burst and large-file burst both PASS
with strong margin. Huge single-payload FAILS with a specific,
reproducible root cause (§3, Test \#2 notes). Per §9's own rule, Section
5D remains blocked until Test \#2 is fixed and the full checklist is
re-run from Section 3.**

2\. Test environment setup

☒ Reference hardware identified and available (same class of machine
used for prior 5C-i / 6 / 7A / 7B checkpoints).

☒ Destination folder for the small-file burst test is clean and
untouched — do NOT delete or modify it mid-run.

☒ Debug logging enabled per the 4B.2 standard (INFO/WARNING/DEBUG levels
as specified) so every run is grep-able afterward. Confirmed sufficient
— every finding below was reconstructed from these logs without needing
to re-run.

☐ A second/third device available for the fleet-lease tests (#6–8) — NOT
exercised this session (optional for this checkpoint; required before
shipping 5D).

3\. Core throughput re-verification (base 8-test protocol, tests \#1–#3)

These three are the ones that have failed at every prior checkpoint
(5C-i, 6, pre-7A). They were run first.

|        |                                                                |                                                                                                                              |                      |
|--------|----------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------|----------------------|
| **\#** | **Check**                                                      | **Pass condition**                                                                                                           | **Result**           |
| 1      | Test \#1 — Small-file burst baseline                           | gate4 climbs past 1 permit within the AIMD window's normal cadence; sustained 9,000–11,000 files/hour on reference hardware. | PASS — see note 1    |
| 2      | Test \#2 — Huge single-payload                                 | Sustains the fresh per-device BASELINE_MBPS_LARGE for the full transfer; LARGE_PAYLOAD_SEMAPHORE byte-for-byte unchanged.    | FAIL — see note 2    |
| 3      | Test \#3 — Mixed workload (small burst + concurrent huge file) | Gate 0/3 don't starve the huge transfer; Gate 1/2 don't starve the burst. No chunk exceeds MAX_CHUNK_RETRY_ATTEMPTS.         | NOT RUN — see note 3 |

Notes for future test — Section 3

- Note 1 (Test \#1): gate4 correctly climbed off its tick-1 floor via
  the small-pool headroom probe (16→32, reverting to 16 the next tick —
  organic tracking, not a leaked probe value). Measured directly from
  file-lifecycle timestamps (first file dispatched at sender to last
  file hash-confirmed at receiver): 1,342/1,342 files in 124 seconds,
  100% hash-verified = ~38,961 files/hour average, with a real sustained
  plateau of ~38,000–52,000 files/hour after a ~25s ramp-up. This is
  4–5x the checklist's 9,000–11,000 target. The old target is the
  pre-optimization (5C-i era) calibration baseline and is now stale —
  recommend updating the pass condition in this section to reflect the
  current ~40,000+ fph baseline so future runs aren't flagged as
  anomalous for beating an outdated number. The ThrottleMonitor's own
  rolling 'fph=' log field read 0 only at the true edges of the run
  (before any file had completed, and after the burst drained with
  nothing left in flight) — this is expected windowing behavior, not a
  bug, and should not be treated as a failure signal in future reviews.

- Note 2 (Test \#2): FAIL, 0/103 chunks succeeded. Root cause: a
  file-write-stability race in the sender's watcher. Sequence in the
  sender log — Created event on huge_single.bin, chunk-read workers
  dispatched in the same instant, a Modified event on the same file
  arrives immediately after (logged as 'duplicate/in-flight, skipping'),
  then all 103 parallel chunk reads fail within ~1 second with
  PermissionError \[Errno 13\]/Windows sharing violation, and the upload
  aborts. The watcher does not currently wait for the writing process to
  release its file handle (no quiet-period or exclusive-open probe)
  before dispatching reads. Small burst files write too fast to expose
  this; the large-burst files had ~2.5 minutes to settle before being
  picked up. The 1GB single payload is the one case in this run both big
  enough and close enough in time to its own write to expose the race.
  Fix: add a file-stability guard (wait for N ms with no further
  Modified events, or an exclusive-open retry with backoff) before
  dispatching chunk workers for large single-file payloads. Re-run Test
  \#2 only once fixed; Tests \#1 and \#3 (burst) results already stand.

- Note 3 (Test \#3): NOT independently exercised this session — the
  small-file burst and large-file burst ran as separate, sequential
  projects rather than a true concurrent mixed workload. However, a real
  knock-on effect was observed: the Test \#2 chunk failures triggered a
  genuine \[Gate:disk_io\] DECREASE event on the shared disk_io gate
  starting immediately after the failures began, which measurably
  affected gate4 during the concurrently-running large-file-burst test.
  This is a useful real-world data point on Gate 0/3 vs 1/2 interaction
  but does not substitute for a deliberate mixed-workload run. Owed
  before Section 5D: an actual concurrent small-burst + huge-payload run
  once Test \#2's fix is in.

4\. Stage-specific checks — 7A

|        |                                                 |                                                                                                                                                                                             |            |
|--------|-------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|------------|
| **\#** | **Check**                                       | **Pass condition**                                                                                                                                                                          | **Result** |
| 1      | Small pool reads current_limit, not bdp_lanes() | gate4 is derived from admission/bandwidth/disk_io's own AIMD current_limit values, not the passive bytes-in-flight calculation — confirm gate4 is no longer floored at 1 for a healthy run. | PASS       |

- Confirmed via the 5C-i log fields present on every tick
  (admission_ceiling, small_share_ceiling, large_share_ceiling); gate4
  held at its derived floor (16) during ramp-up, not stuck at 1, and
  climbed correctly once headroom opened.

5\. Stage-specific checks — 7B

|        |                                               |                                                                                                                     |            |
|--------|-----------------------------------------------|---------------------------------------------------------------------------------------------------------------------|------------|
| **\#** | **Check**                                     | **Pass condition**                                                                                                  | **Result** |
| 1      | gate4 tracks admission, not a quiet veto gate | On a clean run, gate4 tracks admission.current_limit — not a lower, quietly-under-climbed bandwidth/disk_io number. | PASS       |
| 2      | Veto still works on real degradation          | A genuine bandwidth or disk_io degradation still pulls gate4 down immediately via in_decrease_state().              | PASS       |

- Note (7B-2): not a deliberately induced degradation, but a real one
  occurred organically — the Test \#2 chunk-read failures triggered
  \[Gate:disk_io\] DECREASE -\> 806.452 (failures=6, p95=109ms) within
  the same tick window, confirming the veto path reacts correctly to
  genuine failures, not just synthetic ones.

6\. Stage-specific checks — 7C

|        |                                                    |                                                                                                       |                                           |
|--------|----------------------------------------------------|-------------------------------------------------------------------------------------------------------|-------------------------------------------|
| **\#** | **Check**                                          | **Pass condition**                                                                                    | **Result**                                |
| 1      | Probe fires on schedule                            | Fires roughly every SMALL_POOL_PROBE_INTERVAL_TICKS ticks — confirm via the headroom probe log line.  | PASS                                      |
| 2      | Probe respects its caps                            | Probe value never exceeds SMALL_POOL_PROBE_MAX_ABS or 5C-i's small_share_ceiling.                     | PASS                                      |
| 3      | Probe does not fire during cooldown                | No probe line appears while fleet cooldown is active.                                                 | PASS (no cooldown observed to contradict) |
| 4      | Probed tick reverts to organic tracking            | The tick after a probed tick follows admission's organically-climbed current_limit — no leak forward. | PASS                                      |
| 5      | Real trouble after a probe still triggers decrease | A failing window immediately after a probed tick triggers normal multiplicative-decrease.             | NOT DIRECTLY EXERCISED — see note         |

- Note (7C-1/2/4): 10 probe events logged at roughly a 90-second cadence
  in the reviewed window, each stepping 16→32 (never exceeding the
  ceiling), with the following tick always reverting cleanly to the
  organic value (e.g. tick 48 gate4=32 → tick 49 gate4=16).

- Note (7C-5): no probed-tick-immediately-followed-by-failure sequence
  occurred naturally in this run's log window. The Gate:disk_io DECREASE
  observed (from Test \#2's chunk failures) did not happen to land on
  the tick right after a probe. Recommend a targeted re-check on the
  next hardware pass: deliberately induce a failure on the tick
  immediately following a logged probe line and confirm decrease still
  fires normally.

7\. Final sign-off — full 5C-i Closure Checklist, end-to-end

Not yet run — blocked on Test \#2's fix per §9's own rule ('re-run this
entire checklist from Section 3 after any fix'). Placeholder retained
below for the eventual full 8-test sign-off pass.

|        |                                  |                                                                                                                |                                                                                            |
|--------|----------------------------------|----------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------|
| **\#** | **Check**                        | **Pass condition**                                                                                             | **Result**                                                                                 |
| 1      | Test \#1 — Small-file burst      | ≥ 9,000–11,000 files/hour SUSTAINED, 100% chunk/file success rate, 100% post-transfer checksum accuracy.       | PASS THIS RUN — see note 1 above (not yet re-run as part of a full 8-test end-to-end pass) |
| 2      | Test \#2 — Huge single-payload   | Sustains fresh BASELINE_MBPS_LARGE, 100% success rate, verified checksum match, zero partial/failed transfers. | FAIL — 0/103 chunks; not eligible for sign-off until fixed                                 |
| 3      | Test \#3 — Mixed workload        | Both \#1's and \#2's 100%-accuracy/100%-success requirements hold simultaneously.                              | NOT RUN                                                                                    |
| 4      | Test \#4 — Low-spec device       | Floor guarantees forward progress — no gate collapses to zero, no permanent stall.                             | NOT RUN                                                                                    |
| 5      | Test \#5 — High-spec device      | No artificial ceiling holds throughput below hardware capability.                                              | NOT RUN                                                                                    |
| 6      | Test \#6 — Fleet thundering-herd | Token bucket prevents a joint quota breach across N servers starting together.                                 | NOT RUN (needs 2nd/3rd device, see §2)                                                     |
| 7      | Test \#7 — Fault injection       | Stale-lease expiry reclaims tokens within 2× MONITOR_TICK_INTERVAL of a killed server.                         | NOT RUN (needs 2nd/3rd device, see §2)                                                     |
| 8      | Test \#8 — Clock skew            | Cooldown logic unaffected — server-timestamp based, not local-clock based.                                     | NOT RUN (needs 2nd/3rd device, see §2)                                                     |

*Per 5B-ii §3: do not mark this closed from a single run. Re-run tests
\#1 and \#2 back-to-back at least twice, log
throughput/success-rate/checksum results per run, and confirm all three
numbers independently. A throughput pass with even one silent checksum
mismatch is not a pass. Test \#1 has one clean run logged so far (100%
hash-confirmed) — needs at least one more independent run before it can
count toward final sign-off; Test \#2 needs the fix first.*

8\. Sign-off

|                                                                          |            |                            |
|--------------------------------------------------------------------------|------------|----------------------------|
| **Tested by**                                                            | **Date**   | **Overall result**         |
| MPSAS test session (sender: LAPTOP-KQPCUKIE / receiver: DESKTOP-Q7KSOES) | 2026-07-18 | FAIL — blocked on Test \#2 |

9\. What happens after this checklist passes

If everything above is Pass:

- Section 5C, Section 6, and Section 7 are all formally closed — this
  single end-to-end run is the shared sign-off for all three.

- Bump VERSION from 25.6C to 25.7 (or 25.7C) and write a consolidated
  CHANGES_v25.7.md entry referencing 7A, 7B, and 7C together.

- Cleared to open Section 5D (requeue / throughput-floor enforcement).

- Carry forward every new caution from Sections 6 and 7 into the Section
  5F consolidated caution list.

Status: NOT YET PASS — apply per 'If anything above is Fail':

- Do not proceed to 5D.

- Root-cause written up in §3 note 2 above: file-write-stability race in
  the watcher's Created-event handler, causing a Windows sharing
  violation on all 103 chunks of the huge single-payload file. This is a
  new failure mode, not a repeat of a previously-fixed pattern (frozen
  estimator, direction-routing bug, unbounded retry, floored lane count,
  quiet veto gate) — confirmed by checking each of those against this
  failure signature; none match.

- Fix owed as its own sub-section (suggest 7D or 7C-fix): add a
  file-stability guard before dispatching chunk workers for
  newly-created large payloads.

- Re-run this entire checklist from Section 3 after the fix — not just
  Test \#2 — per this section's own rule, since a second full
  small-burst run is also needed for the 5B-ii §3 double-confirmation
  requirement.

10\. Reference — full guide chain this checklist draws from

- MPSAS_Section5C_Split_Developer_Guide.docx — 5C-i / 5C-ii, original
  Closure Checklist

- MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx —
  bdp_lanes(), test \#1/#2 pass-condition upgrade (100% success +
  checksum)

- MPSAS_Section6_Split_Developer_Guide.docx — 6A/6B/6C, §3 real-hardware
  re-verification

- MPSAS_Section7_Split_Developer_Guide.docx (referenced in
  CHANGES_v25.7A/7B/7C.md — not in this upload set) — 7A/7B/7C, §3
  combined checkpoint framing

- CHANGES_v25.7A.md, CHANGES_v25.7B.md, CHANGES_v25.7C.md — source of
  the stage-specific checks in Sections 4–6 above

- This report: MPSAS_v25.7C_Verified_Test_Report_Rev2.docx (2026-07-18
  run) — full log-derived evidence and methodology behind every result
  and note above.
