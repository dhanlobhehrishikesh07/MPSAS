# MPSAS — Consolidated Caution Reference (v25.4C)

Single source of truth for "don't do this" rules across the whole
Dynamic Multi-Gate Throttling system. Gathered here per
`MPSAS_Section4_Split_Developer_Guide.docx` §4C.2 so nobody has to dig
through six changelogs to find them. **Update this file, not just code
comments, any time a formula or rule changes** — that instruction is
itself one of the rules below.

| # | Rule | Why | Source |
|---|------|-----|--------|
| 1 | No hand-picked performance ceiling, ever. | A fixed number can't adapt to the fleet's actual varying hardware/network conditions — tighten the safety-ceiling formula or window rule instead. | Guide 1.5, 2.3 |
| 2 | No absolute AIMD steps. | Every increase/decrease is relative to the device's own calibrated baseline, or a fast device gets throttled like a slow one. | Guide 2.4 |
| 3 | No single-sample decisions. | One bad tick isn't evidence — every decrease requires the windowed, multi-signal check. | Guide 2.5 |
| 4 | No bypassing the fleet lease from a local gate. | Gate 4 is always `min(local, fleet_lease)` — a device that ignores the lease can blow the shared quota alone. | Guide 3.3 |
| 5 | No local device time for shared Firebase flags. | Clock skew between devices breaks cooldown/lease logic — server timestamps only. | Guide 3.4 |
| 6 | Don't treat the 9,000–11,000 files/hour baseline as a one-time target. | It's a live floor, re-checked every tick, not a box to check once. | Guide 4A.3 |
| 7 | Don't calibrate while fleet-wide cooldown is active. | Numbers taken under contention under-provision the device until next restart. | Guide 2.4 |
| 8 | Don't blend the small-file baseline and the huge-payload baseline into one number. | `BASELINE_FILES_PER_HOUR` and `BASELINE_MBPS_LARGE` measure different workloads — one blended number produces false positives on normal file-size variance. | Guide 4A.3 |
| 9 | When in doubt, decrease is always the safe direction; increase is the risky one. | Keep that asymmetry in any future refactor — an inverted asymmetry fails toward "too aggressive," not "too conservative." | Guide 1.2 |
| 10 | Never add logging retroactively after an incident. | By the time something breaks, the data that would explain it is already gone — ship the logging standard (4B.2) from day one. | Guide 4C.1 step 7 |
| 11 | Don't flip on floor enforcement or fleet coordination for real traffic until the real-hardware test protocol has actually been run. | Simulation-only passes (see v25.4B) exercise the same code path but not real device/network variance — see **OUTSTANDING GATE** below. | Guide 4C.1 steps 4-6; CHANGES_v25.4B.md |

## OUTSTANDING GATE — do not skip this section

**Update (v25.4D):** `start_monitor()` is now wired into `threads.py`'s
normal startup path (see `CHANGES_v25.4D.md`) — it is no longer
"must be called explicitly." This makes the OUTSTANDING status below
*more* urgent to close out, not less: the monitor now runs on every
real server start, so the real-hardware protocol should be run and
this section updated to CLEARED as soon as it genuinely has been —
don't leave this section stale now that the code path is live by default.

As of this release, `sync_engine/throttle_monitor.py` has **not** been
run against real reference/low-spec/high-spec hardware
(`run_against_real_hardware()` is still a manual step — see
`CHANGES_v25.4B.md`), and `BASELINE_MBPS_LARGE` is still `None`. That
means, per the guide's own rollout gates:

- Step 3 (dev-hardware wiring) — clear to proceed.
- Steps 4–5 (single-device / fleet tests **on real hardware**) — **not
  yet satisfied**. The 8/8 pass recorded in
  `logs/section4b_test_results.jsonl` is a simulation pass, not a
  real-hardware pass.
- Step 6 (enable throughput-floor enforcement by default) — **blocked**
  until step 4/5 close out for real. Do not change
  `start_monitor()` from "must be called explicitly" to "called
  automatically at server startup" until that sign-off exists.

Whoever runs the real-hardware pass should append results to
`logs/section4b_test_results.jsonl` and then update this file to move
rule #11's status from OUTSTANDING to CLEARED, with a date and the
hardware used.
