**MPSAS — Real-Hardware Verification Checklist**

*Section 7 (7A + 7B + 7C) combined checkpoint — closes Section 5C / 6 /
7*

Current code version: v25.7C \| VERSION file: 25.6C (not yet bumped) \|
Status: code-complete, hardware-unverified

**1. Where we are**

Code is complete and in-process tests pass through v25.7C (114/114
across the full regression suite, including 8/8 new 7C tests). No
real-hardware pass has been run since v25.6C shipped — 7A, 7B, and 7C
were each coded on top of the last without the individual hardware
checkpoints their own change notes called for. This document is the
single combined hardware pass that closes that gap, per the guide's own
rule that 7A+7B+7C are verified together, not one at a time.

> *Do not start Section 5D, and do not touch gate.py /
> throttle_monitor.py / config.py for any new feature, until every box
> below is checked and every result says Pass.*

**2. Test environment setup**

> **☐** Reference hardware identified and available (same class of
> machine used for prior 5C-i / 6 / 7A / 7B checkpoints).
>
> **☐** Destination folder for the small-file burst test is clean and
> untouched — do NOT delete or modify it mid-run (this was the trigger
> for the 6C retry-loop bug; the fix should now handle it gracefully if
> you deliberately test it, but the baseline run itself must be
> undisturbed).
>
> **☐** Debug logging enabled per the 4B.2 standard (INFO/WARNING/DEBUG
> levels as specified) so every run is grep-able afterward.
>
> **☐** A second/third device available for the fleet-lease tests (#6–8)
> if this session will also re-run those — optional for this checkpoint,
> required before shipping 5D if not already green.

**3. Core throughput re-verification (base 8-test protocol, tests
\#1–#3)**

These three are the ones that have failed at every prior checkpoint
(5C-i, 6, pre-7A). They are the highest-value tests to run first.

| **\#** | **Check**                                                      | **Pass condition**                                                                                                                                                   | **Result (Pass / Fail)** |
|--------|----------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------|
| 1      | Test \#1 — Small-file burst baseline                           | gate4 climbs past 1 permit within the AIMD window's normal cadence (not stuck at tick 1's value); sustained 9,000–11,000 files/hour on reference hardware.           |                          |
| 2      | Test \#2 — Huge single-payload                                 | Sustains the fresh per-device BASELINE_MBPS_LARGE (5C-ii) for the full transfer; LARGE_PAYLOAD_SEMAPHORE behavior is byte-for-byte unchanged from the pre-7A run.    |                          |
| 3      | Test \#3 — Mixed workload (small burst + concurrent huge file) | Gate 0/3 don't starve the huge transfer; Gate 1/2 don't starve the burst. No chunk produces more than MAX_CHUNK_RETRY_ATTEMPTS log lines even under induced failure. |                          |

**4. Stage-specific checks — 7A**

| **\#** | **Check**                                       | **Pass condition**                                                                                                                                                                                       | **Result (Pass / Fail)** |
|--------|-------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------|
| 1      | Small pool reads current_limit, not bdp_lanes() | gate4 is derived from admission/bandwidth/disk_io's own AIMD current_limit values, not the passive bytes-in-flight calculation — confirm via log that gate4 is no longer floored at 1 for a healthy run. |                          |

**5. Stage-specific checks — 7B**

| **\#** | **Check**                                     | **Pass condition**                                                                                                                             | **Result (Pass / Fail)** |
|--------|-----------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------|
| 1      | gate4 tracks admission, not a quiet veto gate | On a clean run, gate4 tracks admission.current_limit — not a lower, quietly-under-climbed bandwidth/disk_io number.                            |                          |
| 2      | Veto still works on real degradation          | A genuine bandwidth or disk_io degradation (e.g. deliberately throttling the link) still pulls gate4 down immediately via in_decrease_state(). |                          |

**6. Stage-specific checks — 7C**

| **\#** | **Check**                                          | **Pass condition**                                                                                                                                                                                | **Result (Pass / Fail)** |
|--------|----------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------|
| 1      | Probe fires on schedule                            | The scheduled headroom probe fires roughly every SMALL_POOL_PROBE_INTERVAL_TICKS ticks — confirm in log via the '\[ThrottleMonitor\] small-pool headroom probe: X -\> Y for this tick only' line. |                          |
| 2      | Probe respects its caps                            | Probe value never exceeds SMALL_POOL_PROBE_MAX_ABS or 5C-i's small_share_ceiling, even on a device where doubling would.                                                                          |                          |
| 3      | Probe does not fire during cooldown                | No probe line appears while fleet cooldown is active.                                                                                                                                             |                          |
| 4      | Probed tick reverts to organic tracking            | The tick immediately after a probed tick shows gate4 following admission's own organically-climbed current_limit — the probed value does not leak forward.                                        |                          |
| 5      | Real trouble after a probe still triggers decrease | A failing window immediately after a probed tick triggers the normal multiplicative-decrease exactly as it would for organic traffic — no special protection for probed concurrency.              |                          |

**7. Final sign-off — full 5C-i Closure Checklist, end-to-end**

Only after every box above is checked and every result is Pass: re-run
the complete original 8-test protocol end-to-end (not just \#1–#3) for
the actual 9,000–11,000 files/hour sign-off. This is what formally
closes Section 5C, 6, and 7 together.

| **\#** | **Check**                        | **Pass condition**                                                                                             | **Result (Pass / Fail)** |
|--------|----------------------------------|----------------------------------------------------------------------------------------------------------------|--------------------------|
| 1      | Test \#1 — Small-file burst      | ≥ 9,000–11,000 files/hour SUSTAINED, 100% chunk/file success rate, 100% post-transfer checksum accuracy.       |                          |
| 2      | Test \#2 — Huge single-payload   | Sustains fresh BASELINE_MBPS_LARGE, 100% success rate, verified checksum match, zero partial/failed transfers. |                          |
| 3      | Test \#3 — Mixed workload        | Both \#1's and \#2's 100%-accuracy/100%-success requirements hold simultaneously.                              |                          |
| 4      | Test \#4 — Low-spec device       | Floor guarantees forward progress — no gate collapses to zero, no permanent stall.                             |                          |
| 5      | Test \#5 — High-spec device      | No artificial ceiling holds throughput below hardware capability.                                              |                          |
| 6      | Test \#6 — Fleet thundering-herd | Token bucket prevents a joint quota breach across N servers starting together.                                 |                          |
| 7      | Test \#7 — Fault injection       | Stale-lease expiry reclaims tokens within 2× MONITOR_TICK_INTERVAL of a killed server.                         |                          |
| 8      | Test \#8 — Clock skew            | Cooldown logic unaffected — server-timestamp based, not local-clock based.                                     |                          |

> *Per 5B-ii §3: do not mark this closed from a single run. Re-run tests
> \#1 and \#2 back-to-back at least twice, log
> throughput/success-rate/checksum results per run, and confirm all
> three numbers independently. A throughput pass with even one silent
> checksum mismatch is not a pass.*

**8. Sign-off**

|               |          |                                  |
|---------------|----------|----------------------------------|
| **Tested by** | **Date** | **Overall result (Pass / Fail)** |
|               |          |                                  |

**9. What happens after this checklist passes**

**If everything above is Pass:**

- Section 5C, Section 6, and Section 7 are all formally closed — this
  single end-to-end run is the shared sign-off for all three.

- Bump VERSION from 25.6C to 25.7 (or 25.7C, matching whatever
  convention the project has been using) and write a consolidated
  CHANGES_v25.7.md entry referencing 7A, 7B, and 7C together.

- You are cleared to open Section 5D (requeue / throughput-floor
  enforcement). 5D was explicitly blocked until this pass because it
  builds on a throughput-floor number whose meaning 5B-ii changed — that
  dependency is now satisfied.

- Carry forward every new caution from Sections 6 and 7 into the Section
  5F consolidated caution list, same discipline every prior sub-section
  has followed.

**If anything above is Fail:**

- Do not proceed to 5D. Treat a failure the same way every prior
  checkpoint in this project has been treated: root-cause it back to the
  specific gate/module responsible, write it up the same way
  6A/6B/6C/7A/7B were written up, and ship a fix as its own sub-section
  before re-testing.

- If the failure looks like a repeat of a pattern already fixed once
  (frozen estimator, direction-routing bug, unbounded retry, floored
  lane count, a quiet veto gate) — check whether it's a genuine
  regression in that fix before assuming it's something new.

- Re-run this entire checklist from Section 3 after any fix — do not
  resume from the point of failure only.

**10. Reference — full guide chain this checklist draws from**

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
