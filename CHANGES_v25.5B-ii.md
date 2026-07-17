# MPSAS v25.5B‑ii — Dynamic BDP-Based Lane Derivation (regression fix for Section 5B)

Companion: `MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx`.
Companions to this section: `MPSAS_Section5_RootCause_Developer_Guide.docx`
(Sections 5A–5F) and `MPSAS_Section5C_Split_Developer_Guide.docx`
(5C‑i/5C‑ii). This release exists because the real-hardware retest
mandated by 5C‑i.3/5C‑ii.3 found a regression that traces back to Section
5B, not to 5C‑i's pool split. This is the permanent, structural fix — not
a retuned constant.

## The bug

`gate.rate_to_lanes()` converted a measured rate into a lane count using
two constants that were never derived from anything live:
`config.CHUNK_SIZE` (fixed 10MB) and `config.target_seconds_per_chunk()`
(a fixed ~70% of a gate's static `latency_threshold_ms`, ~3.5s). With
those two fixed, a device needed >= ~22.9 Mbps of real bandwidth just to
clear 1.0 lane. Below that — a normal upload speed for most real
connections — the formula floored `TRANSFER_SEMAPHORE` at 1 permit
regardless of the admission ceiling. The exact same formula, reused
verbatim by 5C‑i for `LARGE_PAYLOAD_SEMAPHORE`, had the identical bug.
Once floored at 1 permit, completions became too sparse to fill the AIMD
windows that would otherwise let a gate climb back up — a
self-reinforcing cold start with no built-in exit.

## The fix

- **`sync_engine/gate.py`**
  - `rate_to_lanes()` **removed**. Replaced by two functions:
    - `rate_to_bytes_per_sec(rate_value, unit)` — unit conversion only
      (Mbps/MB-per-sec -> bytes/sec), kept separate so it's independently
      testable and reusable.
    - `bdp_lanes(throughput_bytes_per_sec, p95_latency_seconds,
      bytes_per_chunk)` — THE root-cause fix. Standard Bandwidth-Delay
      Product / Little's Law: `lanes = throughput_bytes_per_sec *
      p95_latency_seconds / bytes_per_chunk`, using only live
      measurements. No hand-picked time budget remains anywhere in the
      formula.
  - `Gate` class: new `p95_latency_ms` attribute, refreshed every
    `evaluate()` call once the window is full — the "readable attribute"
    5B‑ii.2.1 asks for. New `seed_bootstrap(p95_latency_seconds)` and
    `current_p95_latency_seconds()` — the calibration-seeded cold-start
    bootstrap (5B‑ii.2.4): returns the live rolling p95 once available,
    else the bootstrap seed, else `None`. Control hands over from seed to
    live reading automatically once the rolling window fills.
- **`sync_engine/config.py`**
  - `target_seconds_per_chunk()` and `TARGET_CHUNK_LATENCY_MARGIN`
    **removed** (no longer used by any call site). `CHUNK_SIZE` is
    unchanged — real transfers still chunk at 10MB; only the lane-count
    math stopped assuming a fixed completion time for that chunk.
- **`sync_engine/calibration.py`**
  - New `derive_bootstrap_p95_seconds(rate_samples, probe_mb, unit)` —
    reconstructs a genuine per-trial completion-time distribution from
    calibration's own already-gathered bandwidth/disk rate samples
    (`elapsed = probe_bytes / rate_bytes_per_sec`, exact algebraic
    inversion of how those samples were recorded) and returns their p95,
    rather than inventing a fourth kind of calibration probe.
  - `run_startup_calibration()`: after building the `gates` dict, calls
    `gates["bandwidth"].seed_bootstrap(...)` (from whichever of
    upload/download was the bottleneck direction, same convention 5A
    already used for floor derivation) and `gates["disk_io"].
    seed_bootstrap(...)`. `admission` is excluded — same reason it's
    excluded from rate->lane conversion everywhere else (5B.5/5F caution
    #108). The `[Calibration] DONE ...` log line and `raw` diagnostics
    dict now also surface both bootstrap seeds.
- **`sync_engine/throttle_monitor.py`**
  - Both call sites updated to the new formula:
    - `_run_tick()`'s small-pool derivation: `rate_to_bytes_per_sec()` +
      `gate.current_p95_latency_seconds()` feed `bdp_lanes()`, replacing
      the old `rate_to_lanes()`/`target_seconds_per_chunk()` pair.
      `admission` is still excluded from conversion (unchanged from 5B).
    - `_derive_large_payload_pool_target()`'s large-pool derivation:
      `BASELINE_MBPS_LARGE` (5C‑ii) converted through the same
      `rate_to_bytes_per_sec()` + `bdp_lanes()`, using the bandwidth
      gate's own live `current_p95_latency_seconds()` — one shared
      function, both pools, the structural point of this fix (5B‑ii.2.2).
  - Module docstring's Section 5B block updated to note it is superseded
    by 5B‑ii below it; the full root-cause writeup is preserved for
    history.
- **`sync_engine/state.py`** — unchanged (read-only reference, per the
  guide's own file list — `resize_transfer_semaphore()`/
  `resize_large_payload_semaphore()` are unaffected; only the value fed
  into them changed).
- **`tests/test_units_section5b.py` → `tests/test_units_section5b_ii.py`**
  (renamed, rewritten, 16 tests) — `rate_to_bytes_per_sec()` unit
  conversion correctness (including the "Mbps and MB/s are not
  interchangeable" regression check), `bdp_lanes()` linearity in every
  input, the specific low-bandwidth-no-longer-floors-at-1-lane regression
  case, `Gate.seed_bootstrap()`/`current_p95_latency_seconds()` handover
  behavior, and the corrected `min()` construction reproduced end-to-end
  with the new formula.
- **`tests/test_pool_split_section5c_i.py`** — updated to import/use
  `bdp_lanes()`/`rate_to_bytes_per_sec()` instead of the removed
  `rate_to_lanes()`; the three tests that construct a standalone
  `bandwidth` `Gate` now call `seed_bootstrap()` on it first, matching
  what `calibration.py` does in production (without a live/bootstrap p95,
  `bdp_lanes()` correctly floors that gate's lane candidate to 0.0, which
  would silently become the accidental bottleneck instead of the
  condition each test is actually checking for).
- **`tests/test_throttle_monitor_section4b.py`** — tests #1 (small-file
  burst) and #2 (huge single-payload) extended with the 100%-success-rate
  / 100%-checksum-accuracy assertions from this guide's Section 3, on top
  of their existing throughput-only checks. The simulation harness tracks
  simulated per-chunk success/checksum counters; a real-hardware run must
  capture the same counters from the actual transfer/apply path.

## What this does NOT do (scope discipline, guide 5B‑ii + 5F)

- Does not touch `state.py`'s `resize_*` functions, Gate 0's admission
  ceiling, 5C‑i's proportional cap, or the fleet-lease `min()` — all
  downstream of this fix and untouched by it.
- Does not retune `CHUNK_SIZE` or introduce any new hand-picked constant.
  Per the guide's own caution: if a device still floors at 1 lane after
  this ships, the fix is to investigate why its live p95/throughput
  readings are producing a low `lanes_needed`, not to add a workaround
  constant here.
- Does not begin Section 5D (requeue / throughput-floor enforcement) —
  5D builds on a throughput-floor number whose meaning this sub-section
  changes; per the guide's dependency note, 5D must wait until this
  sub-section's own real-hardware re-verification (Section 3) is green.

## Full regression suite (all sections)

```
tests/test_gate_section2.py .................... 9/9
tests/test_calibration_section5a.py ............ 12/12
tests/test_units_section5b_ii.py ............... 16/16   (was test_units_section5b.py, 5B — renamed/rewritten for 5B‑ii)
tests/test_calibration_section5c_ii.py ......... 10/10
tests/test_pool_split_section5c_i.py ........... 18/18
tests/test_throttle_monitor_section4b.py ........ 8/8   (extended: tests #1/#2 now also assert 100% success rate + accuracy)
tests/test_fleet_section3.py ................... 15/15
────────────────────────────────────────────────────────
Total .......................................... 88/88
```

Per Section 3 of the 5B‑ii guide, this sub-section is **not** complete on
these in-process suites alone: test #1 (small-file burst) and test #2
(huge single-payload) must also be re-verified on real reference
hardware, run back-to-back at least twice, with throughput, 100% success
rate, and 100% checksum accuracy all independently confirmed and logged
per the 4B.2 logging standard, before 5C is considered closed and 5D
begins.

## VERSION

`25.5C-i` → `25.5B-ii`
