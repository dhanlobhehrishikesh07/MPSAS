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

As of this release (v25.4E), `start_monitor()` **is** wired into the
app's normal startup path (`threads.py`, v25.4D) and `throttle_monitor.py`
now derives its fleet-quota pool key from `FLEET_POOL_KEY`
(`sync_engine/config.py`, v25.4E fix — see `CHANGES_v25.4E.md`) instead of
each device's own `server_name`, so real multi-device fleet coordination
is now actually wireable, not silently no-op'd per device. `throttle_monitor.py`
has still **not** been run against real reference/low-spec/high-spec
hardware with that fix in place, and `BASELINE_MBPS_LARGE` is still
`None`. That means, per the guide's own rollout gates:

- Step 3 (dev-hardware wiring) — ✅ done, including the fleet-pool-key fix.
- Steps 4–5 (single-device / fleet tests **on real hardware**) — **not
  yet satisfied**. The 8/8 pass recorded in
  `logs/section4b_test_results.jsonl` is a testbench pass (real disk/CPU/
  process timing, fake Firebase backend, one machine) — see
  `MPSAS_testbench_v1`'s own README — not the real-hardware pass this
  gate requires. A prior real two-device session (real Firebase project
  `oneclickserver-new`, devices `LAPTOP-KQPCUKIE_MPSAS_v25_4B_send` /
  `DESKTOP-Q7KSOES_MPSAS_v25_4B_rec`) exercised Gates 0-3 for real but
  predates this fix, so it never exercised a shared fleet pool between
  the two devices — it doesn't count toward the fleet-lease half of this
  gate (tests 6-8). A fresh real multi-device run, with this fix in
  place, is what's needed to actually close that out.
- Step 6 (enable throughput-floor enforcement by default) — **blocked**
  until step 4/5 close out for real, on real hardware, with this fix in
  place.

Whoever runs the real-hardware pass should append results to
`logs/section4b_test_results.jsonl` (with a `"hardware"` tag identifying
it as a real run, not a bench run) and then update this file to move
rule #11's status from OUTSTANDING to CLEARED, with a date and the
hardware/device count actually used.
