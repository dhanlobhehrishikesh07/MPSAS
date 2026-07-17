# MPSAS v25.7A — AIMD-Driven Small-Pool Sizing (root-cause remediation, 1 of up to 3 of Section 7)

Companion: `MPSAS_Section7_Split_Developer_Guide.docx`, Section 7A.

This is the first sub-section of Section 7. This guide exists because the
real-hardware run 6A+6B+6C's own Section 3 mandated was executed, and it
failed 6B's own re-verification bar: gate4 stayed at exactly 1 permit for
all 61/61 ticks of a ~7-minute small-file-burst run, dropping realized
throughput to ~1,455 files/hour against the 9,000–11,000 non-negotiable
baseline. 6A/6B/6C are confirmed working as designed; this defect sits one
layer further upstream, in 5B-ii territory.

## The bug

`throttle_monitor.py`'s `_run_tick()` sized `TRANSFER_SEMAPHORE` (the
small-file pool) with `gate.bdp_lanes()` — Little's Law over BYTES
(`lanes = throughput_bytes_per_sec × p95_latency_seconds ÷ CHUNK_SIZE`).
That formula is exactly right for `LARGE_PAYLOAD_SEMAPHORE`, where the job
is keeping one continuous pipe saturated. It is the wrong question for the
small pool, whose job is parallelizing many independent small files
dominated by fixed per-file overhead, not bytes-in-flight. On real
reference hardware (~6–17 Mbps upload, ~2–6.6s p95 — both gates measuring
correctly), `bdp_lanes()` legitimately computes under 1.0 lane for a 10 MB
`CHUNK_SIZE` on every tick. Meanwhile every gate already runs a full AIMD
loop internally (`evaluate()` updates `current_limit` every tick,
additive-increase on clean windows) — `Gate:admission` uses its own
`current_limit` directly and climbed 4.0 → 16.0 on real hardware, but
`throttle_monitor.py` never read `current_limit` for `Gate:bandwidth` /
`Gate:disk_io`; it discarded it and used a second, passive,
bytes-based number instead. Because concurrency was capped at 1, chunks
never queued, so measured latency looked clean, which kept confirming
"you don't need more than 1" — a biased feedback loop that could not
discover capacity it was never permitted to try.

## The fix

- **`sync_engine/throttle_monitor.py`**
  - New module-level helper `_derive_small_pool_target(admission_gate,
    bandwidth_gate, disk_io_gate)` — reads each gate's own `current_limit`
    (the live output of its own AIMD `evaluate()` loop) and returns
    `int(min(...))`, matching the existing `gate4 = min(...)` contract
    used everywhere else in this codebase. Adds zero new state to
    `gate.py`: `current_limit` already exists on every gate and is
    already covered by `test_gate_section2.py`'s 9/9 passing suite.
    Falls back to the last derived Gate 4 value if none of the three
    gates are populated yet (mirrors the pre-7A empty-list fallback).
  - `_run_tick()`'s small-pool derivation now calls
    `_derive_small_pool_target(...)` instead of building
    `local_limits_as_lane_counts` via `bdp_lanes()` for
    bandwidth/disk_io. All three gates are still `evaluate()`d every
    tick regardless (unchanged — this is what updates `current_limit`).
  - `disk_io`'s `bdp_lanes()` reading is **still computed** every tick
    and captured into `disk_io_lanes` — `LARGE_PAYLOAD_SEMAPHORE`'s
    derivation (`_derive_large_payload_pool_target()`, 5C-i) reuses it
    unchanged, because a huge single payload genuinely is one continuous
    pipe to keep saturated. `LARGE_PAYLOAD_SEMAPHORE` is byte-for-byte
    unchanged by this release.
  - Removed the now-unused `RATE_UNIT_MBPS` import (bandwidth's raw
    reading is no longer converted through `bdp_lanes()` for the small
    pool).

### CAUTION — what this does NOT change

Per the guide's own scoping: this does not modify `gate.py`, `bdp_lanes()`,
or any Section 6 file. `LARGE_PAYLOAD_SEMAPHORE`'s sizing, the 5C-i
proportional cap, the fleet-lease integration, and the floor-at-1 safety
rail in `state.py`'s resize functions are all untouched.

## Tests

`tests/test_throttle_monitor_section7a.py` — 6/6 passing.

1. `_derive_small_pool_target()` reads `min(current_limit)` across the
   three local gates
2. A missing gate is skipped, not treated as a hard failure
3. All three gates missing falls back to the last derived Gate 4 value
4. Core regression: reference-hardware-shaped bandwidth readings that
   legitimately floor `bdp_lanes()` under 1.0 lane no longer floor the
   small pool, because the small pool's derivation never consults it
5. `LARGE_PAYLOAD_SEMAPHORE`'s derivation is untouched — still
   `bdp_lanes()`-driven
6. Reference-hardware regression, end to end: driving the real
   `_run_tick()` across 20 simulated clean ticks shows gate4 climbing
   past 1 — the exact bar pinned at 1 for 61/61 ticks pre-7A

No regressions: the full existing suite (`test_gate_section2.py` 9/9,
`test_units_section5b_ii.py` 16/16, `test_gate_section6a.py` 5/5,
`test_throttle_monitor_section6b.py` 5/5, `test_pool_split_section5c_i.py`
18/18, `test_calibration_section5a.py` 12/12,
`test_calibration_section5c_ii.py` 10/10, `test_fleet_section3.py` 15/15,
`test_throttle_monitor_section4b.py` 8/8, `test_apply_ops_section6c.py`
6/6) still passes unchanged. (`test_apply_ops_section6c.py`'s
`test_reference_hardware_regression_end_to_end` is a real-wall-clock,
daemon-thread test unrelated to any file this release touches; it is
occasionally flaky under load — confirmed passing 3/3 on rerun in
isolation.)

## Real-hardware re-verification (non-negotiable, per guide §3) — NOT run yet

This release is not complete on in-process test suites alone. Before 7B:

1. Re-run the 5C-i Closure Checklist's test #1 (small-file baseline)
   untouched — confirm gate4 climbs past 1 within the AIMD window's
   normal cadence, not stuck at tick 1's value.
2. Grep the fresh log to confirm realized throughput lands back inside
   the 9,000–11,000 files/hour band, not the ~1,455 files/hour measured
   on the run that motivated this guide.
3. Confirm `LARGE_PAYLOAD_SEMAPHORE`'s behavior is byte-for-byte
   unchanged from the pre-7A run.
4. Re-run the mixed scenario (small burst + concurrent large payload)
   and confirm neither pool starves the other.

Do not begin 7B until the above pass on real reference hardware.
