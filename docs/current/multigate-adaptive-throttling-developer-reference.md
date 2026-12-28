> **Document status: Partly old.** See the [register](../governance/DOCUMENT_REGISTER.md).

MPSAS — Dynamic Multi-Gate Adaptive Throttling

*Full Developer Reference — derived directly from the shipped source
(sync_engine/gate.py, config.py, calibration.py, throttle_monitor.py,
state.py), reconciled against Sections 1–7F of the design guides.*

Scope: how many gates exist, every metric/attribute tracked, how they're
wired together, how throttling decisions are made each tick, how metrics
are calculated/updated, internal vs external feeds, how files-per-hour
(FPH) is computed, and how everything is logged and calibrated.

1\. The Five Gates

Defined in gate.py's GATE_TABLE / config.GATE_NAMES, evaluated strictly
in this order (cheapest / most authoritative first, concurrency always
last and derived):

|        |             |                                                        |                    |                    |
|--------|-------------|--------------------------------------------------------|--------------------|--------------------|
| **\#** | **Name**    | **Senses**                                             | **Kind**           | **Cadence**        |
| 0      | admission   | CPU %, RAM %                                           | aimd_soft          | every monitor tick |
| 1      | bandwidth   | achieved MB/s (measured, not rated)                    | aimd_soft          | every monitor tick |
| 2      | disk_io     | achieved read/write MB/s, queue depth                  | aimd_soft          | every monitor tick |
| 3      | api_quota   | Drive/Firebase response headers, 429/503               | authoritative_hard | every API call     |
| 4      | concurrency | derived = min(gate0, gate1, gate2, gate3, fleet_lease) | derived            | every monitor tick |

Only Gates 0/1/2 are real Gate class instances with AIMD state
(constructed in calibration.py, held in state.LOCAL_GATES). Gate 3 is a
hard per-call check living in fleet_client.py, not a Gate object. Gate 4
is not an object either — it's a plain number
(throttle_monitor.\_gate4_limit) recomputed every tick from the other
four.

2\. Per-Gate Attributes (gate.Gate class)

|                               |                                                                                                   |                                          |
|-------------------------------|---------------------------------------------------------------------------------------------------|------------------------------------------|
| **Attribute**                 | **Meaning**                                                                                       | **Set by**                               |
| floor                         | Per-device calibrated minimum; current_limit never goes below it                                  | calibration.py, derive_floor()           |
| safety_ceiling                | Physically-derived max (RAM / measured link / measured disk write); never hand-tuned              | calibration.py compute\_\*\_ceiling()    |
| current_limit                 | Live AIMD value; starts at floor, moves each evaluate()                                           | evaluate()                               |
| window                        | deque(maxlen=20) of (ok, latency_ms) tuples                                                       | record_sample()                          |
| p95_latency_ms                | 95th-percentile latency of the full window; refreshed each evaluate()                             | evaluate()                               |
| bootstrap_p95_latency_seconds | Cold-start seed from this run's calibration trials                                                | seed_bootstrap()                         |
| ewma_p95_seconds              | Continuously blended estimate (alpha=0.15), updated on every sample regardless of window fullness | record_sample()                          |
| samples_seen                  | Total record_sample() calls ever (unbounded, unlike window)                                       | record_sample()                          |
| last_sample_monotonic         | Wall-clock of most recent sample; staleness clock for 6B keepalive probe                          | record_sample()                          |
| \_last_evaluate_was_decrease  | 7B veto flag — was this tick's evaluate() a decrease branch                                       | evaluate(); read via in_decrease_state() |

Construction defaults: window_size=20, increase_step_pct=0.05,
decrease_factor=0.5, cooldown_ticks=3, latency_threshold_ms=5000,
ewma_alpha=0.15 (config.EWMA_ALPHA_P95).

3\. Per-Tick Metric Calculation — evaluate()

Called once per monitor tick, once per gate (admission, bandwidth,
disk_io):

if cooldown_remaining \> 0:  
cooldown_remaining -= 1  
return current_limit \# hold, anti-thrash  
  
if len(window) \< window.maxlen: \# not enough data (\< 20 samples)  
return current_limit \# hold  
  
failures = count of (ok == False) in window  
p95 = nearest_rank_percentile(latencies_in_window, 95)  
self.p95_latency_ms = p95 \# published for bdp_lanes() callers  
  
if failures \>= 2 or p95 \> latency_threshold_ms: \# TWO corroborating
signals required  
current_limit = max(floor, current_limit \* decrease_factor) \# 0.5x —
fast/safe  
cooldown_remaining = cooldown_ticks \# 3 ticks  
\_last_evaluate_was_decrease = True  
else:  
current_limit = min(safety_ceiling, current_limit \* (1 +
increase_step_pct)) \# +5% — slow/cautious  
\_last_evaluate_was_decrease = False  
  
return current_limit

Design invariants (never violated): decrease is the fast/safe direction,
increase is slow/cautious — never inverted. A decrease needs two
corroborating signals, never one bad sample. Every AIMD step is relative
to the gate's own current_limit, so the same code is hardware-portable
across devices.

4\. The p95 Bootstrap Blend — current_p95_latency_seconds() (Section 6A)

This is what bdp_lanes() actually reads for its
"observed_completion_seconds" input. Three regimes:

- Window full (20/20 real samples) → exact rolling percentile (highest
  fidelity).

- Zero real samples yet → calibration bootstrap seed only.

- Partial samples → geometric blend: seed_weight = (1 − ewma_alpha) ^
  samples_seen; blended = seed_weight × bootstrap + (1 − seed_weight) ×
  ewma.

This replaced an earlier all-or-nothing design where a gate that never
quite filled its 20-sample window (observed: only 4 real samples in ~19
minutes on reference hardware) reported a frozen calibration value
forever, with zero credit for the real samples it did get.

5\. Calibration — how floor / ceiling are derived (calibration.py)

run_startup_calibration() runs once per process start, before the
monitor loop begins. It measures each resource with real probes, then
computes:

|           |                                                                                                                          |                                                                                                                                 |
|-----------|--------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------|
| **Gate**  | **Ceiling formula**                                                                                                      | **Floor formula**                                                                                                               |
| admission | min(logical_cores × 4, usable_RAM_MB / avg_worker_footprint_MB); usable_RAM = available_RAM × (1 − headroom_reserve_pct) | min(ceiling, max(1, logical_cores))                                                                                             |
| bandwidth | min(measured_upload_mbps, measured_download_mbps) — the bottleneck direction                                             | derive_floor(bottleneck_direction_samples, ceiling, decrease_factor) — from real observed variance, never a copy of the ceiling |
| disk_io   | measured sustained write MB/s; collapses to 0 if free_disk \< 2× largest_expected_file_mb                                | derive_floor(write_samples, ceiling, decrease_factor)                                                                           |

Additionally, calibration measures a separate large-payload baseline
(BASELINE_MBPS_LARGE) via a 5-chunk / 50MB probe
(LARGE_PAYLOAD_CALIBRATION_MB = 5 × CHUNK_SIZE_MB) — recomputed fresh
every process start, never carried over from a previous boot. And it
seeds each gate's bootstrap p95 (seed_bootstrap()) directly from that
same calibration pass's own trial samples — admission is excluded, since
its output is a count, not a rate, and has no p95-seconds concept.

6\. The Monitor Loop — \_run_tick() (throttle_monitor.py)

Runs every MONITOR_TICK_INTERVAL (default 5s) on a dedicated daemon
thread once start_monitor() is called. Per tick, in order:

1\. Fleet cooldown check  
if fleet_client.is_global_cooldown_active(project):  
hold Gate 4 at its last derived value; skip evaluation this tick  
  
2. 6B keepalive probe (only when NOT in cooldown)  
if bandwidth_gate stale \>= BANDWIDTH_PROBE_INTERVAL_SECONDS (60s):  
fire a 64KB synthetic probe OUTSIDE any semaphore  
report_chunk_result("bandwidth", ok, latency_ms)  
  
3. Evaluate Gates 0/1/2  
admission_gate.evaluate(); bandwidth_gate.evaluate()  
disk_io_gate.evaluate() -\> also converted via bdp_lanes() into  
disk_io_lanes, captured for step 9's reuse  
  
4. Small-pool target (Section 7A/7B — admission is the ONLY positive
source)  
target = admission_gate.current_limit  
for veto_gate in (bandwidth_gate, disk_io_gate):  
if veto_gate.in_decrease_state():  
target = min(target, veto_gate.current_limit) \# can only pull DOWN  
local_derived = int(target)  
  
5. Fleet lease  
requested = max(1, round(local_derived))  
granted = fleet_client.try_lease(project, requested)  
gate4 = max(0, min(local_derived, granted))  
  
6. Proportional cap (Section 5C-i) — hard structural guarantee  
admission_ceiling = admission_gate.safety_ceiling \# physical limit, not
live AIMD value  
large_share_ceiling = max(1, int(admission_ceiling \*
LARGE_PAYLOAD_POOL_RESERVE_PCT)) \# 0.25  
small_share_ceiling = max(1, int(admission_ceiling) -
large_share_ceiling)  
gate4 = min(gate4, small_share_ceiling) \# small + large can NEVER
exceed admission_ceiling  
  
7. 7C headroom probe (anti-endogeneity) — every 12th tick, not during
cooldown  
probe_target = min(gate4 \* 2, 32, small_share_ceiling)  
if probe_target \> gate4: gate4 = probe_target \# THIS TICK ONLY —
reverts naturally next tick  
  
8. resize_transfer_semaphore(gate4) \# small-file pool resized to final
gate4  
  
9. Large-payload pool target (Section 5C-i / 5B-ii — bdp_lanes() still
used here)  
throughput_bps = rate_to_bytes_per_sec(BASELINE_MBPS_LARGE,
"mb_per_sec")  
p95 = bandwidth_gate.current_p95_latency_seconds()  
bdp_candidate = bdp_lanes(throughput_bps, p95, CHUNK_SIZE)  
lease_share = granted \* LARGE_PAYLOAD_POOL_RESERVE_PCT \# slice of the
SAME lease, no 2nd request  
large_target = max(1, min(int(min(bdp_candidate, disk_io_lanes,
lease_share)), large_share_ceiling))  
  
10. resize_large_payload_semaphore(large_target)  
  
11. Periodic fleet upkeep (every FLEET_UPKEEP_EVERY_N_TICKS = 6 ticks,
~30s)  
apply_token_refill(); write_heartbeat(files_per_hour=fph);
reclaim_stale_leases()

7\. BDP Lane Derivation — gate.bdp_lanes() (Section 5B-ii)

lanes_needed = observed_throughput_bytes_per_sec \*
observed_completion_seconds / bytes_per_chunk

Both inputs are always live measurements — never a hand-picked time
budget. This is the standard Bandwidth-Delay Product / Little's Law
formula. It replaced the original rate_to_lanes(), which used a fixed
~3.5s target chunk time and floored real devices under ~22.9 Mbps at
exactly 1 permit forever (a self-reinforcing cold-start deadlock, since
1 permit can't generate enough completions to fill the AIMD window that
would let it climb back out).

Critical nuance (Section 7A): BDP lanes are the right model for the
large-payload pool — one continuous pipe you want kept saturated. They
are the wrong model for the small-file pool, whose real bottleneck is
per-file overhead, not bytes-in-flight; on real hardware bdp_lanes()
legitimately floored under 1.0 lane for a 10MB chunk even on a healthy
6-17 Mbps link, pinning the small pool at 1 permit for 61/61 ticks
(~1,455 files/hr vs. the 9,000-11,000 target). That is why the small
pool moved to reading admission.current_limit directly instead (Section
4) — bdp_lanes() remains exactly right for LARGE_PAYLOAD_SEMAPHORE only.

8\. Files-Per-Hour (FPH) Calculation

Computed by \_rolling_window_stats(window_seconds), reading
state.get_recent_completions():

recent_files, recent_bytes =
state.get_recent_completions(window_seconds)  
file_count = len(recent_files)  
files_per_hour = file_count \* (3600.0 / window_seconds)  
avg_chunks_per_file = sum(recent_files) / file_count \# each entry =
that file's chunk count  
mbps = (sum(recent_bytes) / (1024\*1024)) / window_seconds

Default tick-level window = ROLLING_THROUGHPUT_WINDOW_TICKS(6) ×
tick_interval(5s) ≈ 30s. A separate, much longer window
(ROLLING_LARGE_BASELINE_WINDOW_SECONDS = 45 min) reuses the same
function to compute the rolling large-payload MB/s corroboration.

\_select_active_baseline(avg_chunks_per_file) picks which floor applies
each tick: "files" (BASELINE_FILES_PER_HOUR = 9000) if
avg_chunks_per_file \< 4.0 (config.is_huge_payload() threshold,
HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD), else "mbps" (BASELINE_MBPS_LARGE).
The two baselines are never averaged or blended.
check_throughput_floor() / check_mbps_floor() require
SUSTAINED_BREACH_TICKS = 3 consecutive breaching ticks before triggering
— a single bad tick never fires the alarm. Enforcement itself
(ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT) currently ships False: breaches
are detected and logged live, but no corrective action is wired yet —
that's a later rollout step.

9\. Internal vs External Metric Feeds

Internal (local, per-device)

- CPU %/RAM % → admission gate, sampled via state.\_adjust_velocity()

- Chunk upload success/latency → bandwidth gate, via sync_ops.py calling
  state.report_chunk_result("bandwidth", ok, latency_ms)

- Chunk download + local disk write success/latency → disk_io gate, via
  apply_ops.py calling the same report_chunk_result("disk_io", ...)

- File completions (chunk_count, byte_count) →
  state.record_file_completed(), backing the FPH rolling deques

External (fleet-wide, shared quota)

- fleet_client.try_lease(project, requested) — the one shared
  Drive/Firebase quota pool across every device pointed at the same
  Firebase project (pool key derived from FIREBASE_URL)

- fleet_client.write_heartbeat(project, files_per_hour=fph) — reports
  this device's live FPH fleet-wide

- fleet_client.apply_token_refill() / reclaim_stale_leases() — periodic
  fleet bookkeeping, every 6 ticks

- fleet_client.is_global_cooldown_active(project) — fleet-wide brake
  honored at the top of every tick

- Gate 3 (api_quota) — fed directly from Drive/Firebase response headers
  and 429/503 status codes, checked per API call, not per tick

10\. Logging & Diagnostics

|             |                                                                                         |                                                                                                          |
|-------------|-----------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------|
| **Level**   | **What it captures**                                                                    | **Example**                                                                                              |
| log.section | Module-load / calibration-pass banners                                                  | "MultiGate startup calibration (Section 2)"                                                              |
| log.info    | Calibration summary; probe/keepalive firing; bootstrap seeding                          | "\[Calibration\] DONE in 2.14s ... admission: floor=... ceiling=... \| bandwidth: ... bootstrap_p95=..." |
| log.debug   | Per-tick gate math: evaluate(), record_sample(), bdp_lanes(), consolidated tick summary | "\[ThrottleMonitor\] tick 42: local_derived=6.0 requested=6 granted=6 -\> gate4=6 ... large_target=2"    |
| log.warning | Decreases, sustained breaches, fallback/degraded paths                                  | "\[Gate:bandwidth\] DECREASE -\> 3.2 (failures=2, p95=5210ms...)"                                        |

Every tick ends with one consolidated debug line containing
local_derived, requested, granted, gate4, admission_ceiling,
small_share_ceiling, large_share_ceiling, and large_target — designed to
be the single line needed to diagnose a "why is throughput low right
now" report without re-instrumenting.

11\. Key Tunable Constants (config.py)

|                                                        |                   |                                                             |
|--------------------------------------------------------|-------------------|-------------------------------------------------------------|
| **Constant**                                           | **Value**         | **Purpose**                                                 |
| CHUNK_SIZE                                             | 10 MB             | Unit of transfer work; bytes_per_chunk in bdp_lanes()       |
| BASELINE_FILES_PER_HOUR                                | 9000              | Small-file throughput floor                                 |
| HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD                     | 4.0               | avg_chunks/file classifier: small-file vs huge-payload      |
| LARGE_PAYLOAD_POOL_RESERVE_PCT                         | 0.25              | Large pool's proportional share of admission ceiling        |
| LARGE_PAYLOAD_CALIBRATION_MB                           | 50 (5×CHUNK_SIZE) | Size of the large-payload calibration probe                 |
| ROLLING_LARGE_BASELINE_WINDOW_SECONDS                  | 2700 (45 min)     | Rolling corroboration window for BASELINE_MBPS_LARGE        |
| EWMA_ALPHA_P95                                         | 0.15              | p95 blend smoothing factor (TCP-alpha-like, not per-device) |
| BANDWIDTH_PROBE_INTERVAL_SECONDS                       | 60                | Max staleness before 6B keepalive probe fires               |
| SMALL_POOL_PROBE_MULTIPLIER / INTERVAL_TICKS / MAX_ABS | 2 / 12 / 32       | 7C headroom-probe schedule and bounds                       |
| ROLLING_THROUGHPUT_WINDOW_TICKS                        | 6 (~30s)          | FPH rolling window, tick-level                              |
| SUSTAINED_BREACH_TICKS                                 | 3                 | Consecutive breaching ticks before a floor trigger fires    |
| MONITOR_TICK_INTERVAL                                  | 5s                | Monitor loop cadence                                        |
| FLEET_UPKEEP_EVERY_N_TICKS                             | 6 (~30s)          | Heartbeat / refill / reclaim cadence                        |

12\. End-to-End Wiring Summary

calibration.py (once, at startup) → constructs Gate(admission),
Gate(bandwidth), Gate(disk_io) with device-specific floor/ceiling, seeds
their p95 bootstrap → state.LOCAL_GATES.

sync_ops.py / apply_ops.py (every chunk, at runtime) →
state.report_chunk_result(gate_name, ok, latency_ms) →
Gate.record_sample() → updates window + EWMA.

throttle_monitor.py (every 5s) → evaluate() all three local gates →
derive small-pool target (admission-led, bandwidth/disk_io veto-only)
and large-pool target (bdp_lanes-based) → fleet lease → proportional cap
→ resize both semaphores → periodic fleet heartbeat carrying live FPH.

sync_ops.py's transfer router (config.is_huge_payload()) decides, per
file, whether that file's chunks acquire TRANSFER_SEMAPHORE or
LARGE_PAYLOAD_SEMAPHORE — the same classifier throttle_monitor.py uses
to pick which throughput floor (files vs. mbps) applies that tick.
