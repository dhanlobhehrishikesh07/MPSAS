> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

MPSAS — Real-Hardware Verification Checklist

*Section 7 (7A + 7B + 7C) + Concurrency Fix (7E/7F) — closes Section 5C
/ 6 / 7*

**UPDATED — includes the 2026-07-20 isolated small-file-burst re-test
(two independent waves). FPH throughout is derived from file-lifecycle
timestamps only (first dispatch to last hash-confirmed completion) —
never from the rolling log 'fph=' field. Every completed file's checksum
was verified unique and error-free.**

|                                                  |            |                                    |                                                                                                   |
|--------------------------------------------------|------------|------------------------------------|---------------------------------------------------------------------------------------------------|
| **Session**                                      | **Date**   | **Time window (local, from logs)** | **Content**                                                                                       |
| Session A — v25.7F concurrency-fix verification  | 2026-07-20 | 00:42:14 – 01:22:34                | Small burst (root) + huge_single.bin + huge_single - Copy.bin + mixed workload + large-file burst |
| Session B — isolated small-burst re-test, Wave 1 | 2026-07-20 | 01:58:37 – 02:01:57                | 2,875 files, small-file burst only, nothing else running                                          |
| Session B — isolated small-burst re-test, Wave 2 | 2026-07-20 | 02:05:13 – 02:13:07                | 5,750 files, small-file burst only, nothing else running (started 196s after Wave 1 ended)        |

Current code version: v25.7F \| Status: Tests \#1, \#2, \#3 all PASS.
Tests \#4–8 still outstanding (need 2nd/3rd device).

1\. Where we are

Following the v25.7F concurrency fix (readiness gate + staging-rename),
three verification sessions have now been run:

- Session A (2026-07-20, first pass): huge single-payload x2 + a true
  concurrent mixed workload — all succeeded, but the small-file burst
  ran back-to-back with other heavy transfers and its throughput
  (~32,200 fph) came in below the pre-fix ~38,900 fph baseline, so it
  was left CONDITIONAL pending an isolated re-run.

- Session B (2026-07-20, isolated small-burst re-test): two independent
  small-file-burst waves, run with nothing else in flight, specifically
  to resolve Session A's open question and satisfy 5B-ii §3's
  double-confirmation rule.

**Session B's result: both waves came in well above the pre-fix baseline
(51,750 fph and 43,671 fph), confirming Session A's lower number was
contention noise from running concurrently with other tests, not a real
throughput cost from the new readiness gate. Test \#1 is now a clean
PASS with two independent confirming runs.**

2\. Test environment setup

☒ Reference hardware identified and available.

☒ Destination folder for the small-file burst test was clean and
untouched at the start of each isolated run.

☒ Debug logging enabled per the 4B.2 standard — sufficient to
reconstruct full file-lifecycle timing and per-file checksum uniqueness
without re-running.

☐ A second/third device for fleet-lease tests (#6–8) — still NOT
exercised.

3\. Core throughput re-verification (base 8-test protocol, tests \#1–#3)

|        |                                                                |                                                                                                                                     |                   |
|--------|----------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------|-------------------|
| **\#** | **Check**                                                      | **Pass condition**                                                                                                                  | **Result**        |
| 1      | Test \#1 — Small-file burst baseline                           | gate4 climbs past 1 permit; sustained throughput well above legacy 9,000–11,000 target; two independent confirming runs (5B-ii §3). | PASS — see note 1 |
| 2      | Test \#2 — Huge single-payload                                 | Zero partial/failed transfers, verified checksum match.                                                                             | PASS — see note 2 |
| 3      | Test \#3 — Mixed workload (small burst + concurrent huge file) | Huge transfer and burst both complete without starvation or excess retries.                                                         | PASS — see note 3 |

Notes for future test — Section 3

- Note 1 (Test \#1) — RESOLVED, PASS with double confirmation. Isolated
  re-test (2026-07-20, nothing else running), measured from
  file-lifecycle timestamps only: Wave 1 — 2,875 files,
  01:58:37→02:01:57 (200s) = ~51,750 files/hour. Wave 2 — 5,750 files,
  02:05:13→02:13:07 (474s) = ~43,671 files/hour, separated by a 196s
  pause between the two dispatches. Both waves exceed the pre-fix
  ~38,900 fph baseline measured on v25.7C, and both are far above the
  legacy 9,000–11,000 target. This resolves the prior checklist's open
  concern that the readiness gate's small-file exclusive-open probe was
  costing ~17% of burst throughput — that earlier ~32,200 fph figure was
  contention from running concurrently with huge-payload and
  mixed-workload transfers in the same session, not a real cost of the
  fix. With two independent isolated runs both confirming strong
  throughput, gate4 climbing correctly, and zero errors, 5B-ii §3's
  double-confirmation requirement is satisfied and Test \#1 is a clean
  PASS.

- Note 2 (Test \#2) — huge_single.bin and huge_single - Copy.bin both
  succeeded 103/103 chunks in the prior session, checksum-verified, with
  zero PermissionError/sharing-violation lines. No change this session.

- Note 3 (Test \#3) — mixed_huge.bin transferred successfully while a
  concurrent small-file burst was in flight (prior session); both
  completed, checksum-verified, no chunk exceeded its retry budget. No
  change this session.

- Corruption check (this session): zero ERROR lines in either sender or
  receiver log. Zero checksum-mismatch or quarantine events. 9,125 hash
  computations were logged against 8,625 completed downloads (the
  difference is retry/re-check hashing, not failures); every one of the
  8,625 completed files produced a distinct SHA-256 hash — no
  duplicates, no collisions, no silent overwrite anywhere across both
  waves.

4\. Stage-specific checks — 7A

|        |                                                 |                                                          |            |
|--------|-------------------------------------------------|----------------------------------------------------------|------------|
| **\#** | **Check**                                       | **Pass condition**                                       | **Result** |
| 1      | Small pool reads current_limit, not bdp_lanes() | gate4 derived from AIMD current_limit, not floored at 1. | PASS       |

5\. Stage-specific checks — 7B

|        |                                               |                                                               |                                                                                                            |
|--------|-----------------------------------------------|---------------------------------------------------------------|------------------------------------------------------------------------------------------------------------|
| **\#** | **Check**                                     | **Pass condition**                                            | **Result**                                                                                                 |
| 1      | gate4 tracks admission, not a quiet veto gate | gate4 tracks admission.current_limit.                         | PASS                                                                                                       |
| 2      | Veto still works on real degradation          | Genuine degradation pulls gate4 down via in_decrease_state(). | PASS (carried forward — organic degradation observed and confirmed in the earlier concurrency-fix session) |

6\. Stage-specific checks — 7C

|        |                                                    |                                                       |                                                                     |
|--------|----------------------------------------------------|-------------------------------------------------------|---------------------------------------------------------------------|
| **\#** | **Check**                                          | **Pass condition**                                    | **Result**                                                          |
| 1–4    | Probe schedule / caps / cooldown / revert          | As previously verified.                               | PASS (carried forward from v25.7C evidence)                         |
| 5      | Real trouble after a probe still triggers decrease | Failing window after a probe still triggers decrease. | NOT DIRECTLY EXERCISED — still open, unchanged from prior checklist |

7\. Concurrency Fix — checks (7E/7F)

|        |                                                          |                                                                                                   |                                                                                                                                           |
|--------|----------------------------------------------------------|---------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| **\#** | **Check**                                                | **Pass condition**                                                                                | **Result**                                                                                                                                |
| 1      | Sender readiness gate closes the 0/103 race              | Huge-payload chunk reads only dispatch after proof the writer released the file.                  | PASS — 2/2 huge-file transfers succeeded 103/103, no sharing-violation errors logged.                                                     |
| 2      | Receiver staging-rename prevents partial-file visibility | Real filename never appears until whole-file checksum verified.                                   | PASS — confirmed via apply_ops.py code and .mpsas-part staging lines.                                                                     |
| 3      | Small-file fast path preserved                           | Small files skip the polling loop, single fast probe only, throughput not meaningfully regressed. | PASS — RESOLVED. Two isolated re-runs (51,750 fph, 43,671 fph) both exceed the pre-fix baseline; no regression from the small-file probe. |
| 4      | Unified retry policy                                     | Sender read-retry reuses MAX_CHUNK_RETRY_ATTEMPTS / backoff constants, not a second policy.       | PASS (confirmed in sync_ops.py).                                                                                                          |

8\. Final sign-off — full 5C-i Closure Checklist, end-to-end

Tests \#1–#3 are now all closed with independent confirmation. Tests
\#4–8 remain blocked on a second/third device (see §2). A full
end-to-end 8-test run has not yet been executed as a single combined
pass — recommend running once the additional hardware is available.

|        |                                                   |                                                                                                               |
|--------|---------------------------------------------------|---------------------------------------------------------------------------------------------------------------|
| **\#** | **Check**                                         | **Result**                                                                                                    |
| 1      | Test \#1 — Small-file burst                       | PASS — two independent isolated runs, 51,750 fph and 43,671 fph, 100% hash-confirmed, zero errors both times. |
| 2      | Test \#2 — Huge single-payload                    | PASS — 2/2 runs, 100% success, checksum-verified both times.                                                  |
| 3      | Test \#3 — Mixed workload                         | PASS — genuine concurrent run, both sides completed, checksum-verified.                                       |
| 4-8    | Low/high-spec, fleet, fault injection, clock skew | NOT RUN — still need 2nd/3rd device.                                                                          |

9\. Sign-off

|                                                                             |            |                                                                                  |
|-----------------------------------------------------------------------------|------------|----------------------------------------------------------------------------------|
| **Tested by**                                                               | **Date**   | **Overall result**                                                               |
| MPSAS test session (v25.7F, concurrency fix + isolated small-burst re-test) | 2026-07-20 | PASS on Tests \#1–#3; \#4–8 still outstanding (device-limited, not a code issue) |

10\. What happens next

- Tests \#1, \#2, and \#3 are closed. Do not re-litigate Test \#1's
  throughput unless a future run regresses below the confirmed ~43,000+
  fph floor established here.

- Section 5D remains blocked only on Tests \#4–8, which need a
  second/third device — this is a hardware availability gap, not an open
  code or verification question.

- Once a 2nd/3rd device is available, run Tests \#4–8 and then one full
  combined 8-test end-to-end pass per §8's own rule, for the formal
  Section 5C/6/7 closure sign-off.

- Carry forward into the Section 5F consolidated caution list: the
  file-stability-guard fix (closed), the staging-rename fix (closed),
  and the resolved small-file-probe throughput question (closed, no
  regression — but note that running the small burst concurrently with
  heavy huge-payload transfers, as in Session A, will legitimately
  reduce its throughput via fair gate-sharing; that is expected
  behavior, not a bug, and should not be mistaken for a regression in
  future reviews).

- 7C-5 (real trouble after a probe still triggers decrease) remains the
  one still-open item from the original 7A/7B/7C checklist — recommend a
  deliberate targeted test for this on the next hardware pass.
