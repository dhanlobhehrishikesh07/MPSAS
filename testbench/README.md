# MPSAS Test Bench — one-click local tuning harness

A local test bench for the Dynamic Multi-Gate Throttling system
(`sync_engine/gate.py` + `throttle_monitor.py` + `fleet_client.py`).
It implements the same 8 tests as guide 4B.1 / `CAUTION_REFERENCE.md`,
but drives the **real** code with **real generated workload** — actual
files written and read from disk, actual CPU load, and (for the fleet
tests) actual separate OS processes coordinating over a shared fake
Firebase backend — instead of hand-built `Gate` objects fed fabricated
numbers in one process (`tests/test_throttle_monitor_section4b.py`).

## Quick start

```bash
# All 8 tests, short durations, good for iterating on AIMD constants
python testbench/run_bench.py --hardware "my-laptop"

# Just the single-device tests
python testbench/run_bench.py --tests 1,2,3,4,5

# Just the fleet tests, with 3 simulated devices
python testbench/run_bench.py --tests 6,7,8 --fleet-instances 3

# Guide-length durations (>=5 min per single-device test)
python testbench/run_bench.py --full --hardware "my-laptop"
```

Every run appends to `logs/section4b_test_results.jsonl`, tagged
`"bench": "testbench-v1"` and `"hardware": <what you passed>` so bench
runs are always distinguishable from both the pure-logic simulation
entries and any genuinely real-hardware entries you add later.

## What each test actually does here

| # | What the bench does |
|---|---|
| 1 | Writes real small files in a loop for `--duration` seconds, feeds real write/read latency into the real gates, measures real files/hour via `get_recent_completions()`. |
| 2 | Writes one real large file, repeatedly writes/reads a 10MB chunk from it, measures real sustained MB/s — this number is also printed as a `candidate_BASELINE_MBPS_LARGE` you can sanity-check against a real-hardware run. |
| 3 | Runs the test-1 and test-2 loops on two real threads concurrently, checks neither gate (`bandwidth`, `disk_io`) got starved down to its floor. |
| 4 | Same as test 1, but with `N = cpu_count` background threads busy-looping to create real CPU contention (this machine's stand-in for "deliberately underpowered hardware"). Confirms Gate 4 never collapses to 0. |
| 5 | Same as test 1, with clean/fast signal only (no injected contention). Confirms the gate climbs and isn't capped by anything other than its own calibrated ceiling. |
| 6 | Spawns `--fleet-instances` **real separate processes**, each requesting a full pool's worth of tokens at once against a shared fake-Firebase JSON file. Confirms the token bucket still bounds the joint total. |
| 7 | Spawns a real process that leases tokens and then simply exits (a real "killed mid-lease"), then a real second process that waits past `2 x tick_interval` and calls the real `reclaim_stale_leases()`. |
| 8 | Spawns a real process that writes a cooldown, then a **second real process with its own `time.time()` monkeypatched by +999999s** (an actual per-process clock skew), checking `is_global_cooldown_active()` before and after expiry via absolute epoch targets (immune to process-spawn timing noise). |

## Tuning workflow

1. Run the bench, look at `LOCAL_GATES[name].current_limit` /
   `.floor` / `.safety_ceiling` in the test-3/5 output, and the
   `measured_files_per_hour` / `sustained_mbps` numbers.
2. Adjust `sync_engine/gate.py`'s AIMD constants (`increase_step_pct`,
   `decrease_factor`, `window_size`, `latency_threshold_ms`) or
   `sync_engine/calibration.py`'s floor/ceiling formulas.
3. Re-run the affected tests only (`--tests 3,5`) to iterate fast —
   each single-device test takes `--duration` seconds, not 5 minutes,
   unless you pass `--full`.
4. Once you're happy locally, run the **real** protocol in
   `MPSAS_Real_Hardware_Test_Guide.md` before touching
   `CAUTION_REFERENCE.md` rule #11.

## What this bench does NOT do

- It does not use real Firebase — `testbench/fake_fleet_backend.py` is a
  local JSON file + file lock standing in for it. Real Firebase's own
  transaction retry behavior, quota rules, and network latency aren't
  exercised.
- It does not use a second physical machine — "low-spec"/"high-spec" are
  the same CPU/disk/network with synthetic load added or removed, not a
  genuinely different hardware/thermal envelope.
- It cannot reproduce real WAN jitter or true NTP clock drift between
  machines — test 8's skew is a monkeypatch, not an actual misconfigured
  system clock.
- Note on `sandbox`/CI environments without real Google Drive
  credentials: `calibration.run_startup_calibration()` falls back to a
  conservative floor=ceiling=1.0 Mbps placeholder when Drive is
  unreachable, so test 5's "climbed near ceiling" check may look
  trivially satisfied there. On a machine with a real
  `serviceAccountKey.json`/Drive access it calibrates real numbers.

**Per `CAUTION_REFERENCE.md` rule #11, an 8/8 pass here does not clear
the OUTSTANDING GATE.** Use it to move fast and catch regressions
locally; use `MPSAS_Real_Hardware_Test_Guide.md` for the sign-off that
actually clears rule #11 (separate reference/low-spec/high-spec
machines, a real Firebase project, real network variance).

## Files

- `run_bench.py` — CLI entry point, one function per test, `_record()`
  appends to the shared results log.
- `workload.py` — real file/CPU generators (`make_small_files`,
  `make_huge_file`, `timed_chunk_write_read`, `CpuLoadInjector`).
- `fake_fleet_backend.py` — the cross-process fake Firebase (file lock +
  JSON), installed via the same monkeypatch seam
  `tests/test_throttle_monitor_section4b.py` already uses.
- `workers.py` — picklable entry points for the multiprocessing-based
  fleet tests (6/7/8).
