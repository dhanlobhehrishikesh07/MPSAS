# MPSAS v25.4B — Testing & Logging

Companion: MPSAS_Section4_Split_Developer_Guide.docx, Section 4B only
(original guide §4.4-4.5). Builds on v25.4A's throttle_monitor.py —
this release adds no new runtime logic, only tests and a logging audit,
per the split guide's own framing ("this is the only sub-section that
writes new runtime logic" refers to 4A, not this one).

## What shipped

1. **`tests/test_throttle_monitor_section4b.py` (new).** Standalone
   script (no pytest dependency), same convention as
   `test_gate_section2.py` / `test_fleet_section3.py`. Implements all 8
   required tests from guide Table 4B.1:
   - Tests 3, 6, 7, 8 (mixed workload, thundering-herd, fault injection,
     clock skew) are pure-logic tests run directly against the real
     `gate.py` / `fleet_client.py` code (fake Firebase, no network).
   - Tests 1, 2, 4, 5 (small-file burst, huge payload, low-spec,
     high-spec) are inherently real-hardware measurements. This file
     ships a deterministic **simulation harness** exercising the same
     Gate/AIMD code path as a stand-in, PLUS a documented manual step
     (`run_against_real_hardware()`) that must still be run on actual
     reference/low-spec/high-spec boxes before sign-off. **This
     release is 8/8 in simulation; it is NOT yet 8/8 against real
     hardware** — see CAUTION below.
   - Every run appends one JSON line per test to
     `logs/section4b_test_results.jsonl` (guide 4B.1: "log every run's
     full metrics ... for later comparison"), so this becomes the
     permanent regression suite the guide calls for.

2. **`sync_engine/fleet_client.py` — logging level fix.**
   `reclaim_stale_leases()`'s "lease reclaimed" line was logged at
   WARNING pre-4B. Guide 4B.2's logging standard specifies **INFO** for
   stale-lease reclaim (routine self-healing, not the system actively
   protecting itself) — corrected to `log.info(...)`. No other logging
   changes were needed: an audit against every line item in guide 4B.2
   (calibration INFO, per-tick DEBUG, decrease WARNING, fleet lease
   DEBUG, cooldown WARNING, throughput-floor breach WARNING) found the
   rest already compliant in `gate.py`, `fleet_client.py`,
   `calibration.py`, and `throttle_monitor.py` as shipped in 4A.

## CAUTION — real-hardware confirmation still outstanding

Per guide 4C.1 gate for rollout steps 4-5 ("all 5 [single-device tests]
pass" / "all 3 [fleet tests] pass" — **on real hardware**, not
simulation): tests 1/2/4/5 above are simulation-only until someone runs
`run_against_real_hardware()`'s checklist on real reference/low-spec/
high-spec devices and appends those results to
`logs/section4b_test_results.jsonl`. Do not treat this release as
satisfying 4C's rollout gate until that manual step is done and
recorded. `throttle_monitor.BASELINE_MBPS_LARGE` also remains an
unset TODO until that real huge-payload run supplies the real number
(guide 4A.3 CAUTION box — never guess it, never blend it with the
files/hour baseline).

## Zero-behavior-change check

No production call sites changed. The one logging-level edit changes
what a log line says, not what the code does. `throttle_monitor.py`
remains inert by default (`start_monitor()` is still never called
automatically) — same discipline as v25.1-v25.4A.

*Next: 4C (Rollout & Caution Reference) — ships this in the gated
phases of guide 4C.1, once the real-hardware step above is done.*
