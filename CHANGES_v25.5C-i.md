# MPSAS v25.5C‑i — Large-Payload Dedicated Pool & Proportional Capping (root-cause remediation, part 2 of 5C)

Companion: `MPSAS_Section5C_Split_Developer_Guide.docx`, Section 5C‑i.
Build order note from that guide: 5C‑i consumes `BASELINE_MBPS_LARGE`,
which 5C‑ii (v25.5C‑ii, shipped first) turned from a permanent `None`
placeholder into a real, per-device number. This release is safe to build
only because that number now exists — see the split guide's dependency
note ("build 5C‑ii first ... then 5C‑i second — it needs 5C‑ii's output").

## The bug

Small-file bursts and huge single-payload transfers shared ONE
concurrency pool (`TRANSFER_SEMAPHORE`), sized from one Gate 4 number. The
original design guide's own analogy — a weigh station treating trucks and
motorcycles under different sub-policies on the same road — describes
exactly the split that never actually got built into code. One Gate 4
number was being asked to be simultaneously correct for two workloads
with very different chunk-to-file ratios and latency tolerances; test #3
(mixed workload, `tests/test_throttle_monitor_section4b.py`) exists
precisely because this tension was anticipated. A small-file burst could
starve a concurrent huge-payload transfer down to the same shared pool's
scraps, and vice versa.

## The fix

- **`sync_engine/config.py`**
  - `HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD` (previously a throttle_monitor.py-
    only module constant, guide 4A.3) moved down to this L0 module, value
    unchanged (4.0) — a relocation, not a retune.
  - New `is_huge_payload(chunk_count)` — THE classifier, one
    implementation shared by two call sites: `throttle_monitor.
    _select_active_baseline()` (tick-level rolling average, picks which
    fleet-wide throughput floor applies) and `sync_ops._upload_file_
    chunks()` (a single file's own `total_chunks`, picks which semaphore
    the transfer acquires). Moved here specifically so sync_ops.py (L3)
    can reach it without importing throttle_monitor.py (L4) — the same
    layering reason `report_chunk_result()`/`record_file_completed()`
    live in state.py instead of throttle_monitor.py.
  - New `LARGE_PAYLOAD_POOL_RESERVE_PCT = 0.25` — the large-payload pool's
    proportional share of Gate 0's admission ceiling (guide 5C‑i.2 bullet
    4: "reserve the large-payload share as a proportion of that ceiling,
    never as a fixed lane count"). No guide-specified number; chosen
    conservatively small so the small-file pool — the one with a hard
    numeric success criterion (9,000–11,000 files/hour) — keeps the
    majority share by default.
- **`sync_engine/state.py`**
  - New `LARGE_PAYLOAD_SEMAPHORE` — the dedicated huge-payload pool,
    completely independent of `TRANSFER_SEMAPHORE`. Starts at 1 permit
    (no static hardware-derived default exists for this pool the way
    `DYNAMIC_MAX_LANES` exists for the small-file pool — "never start
    optimistic," same philosophy as `Gate.current_limit` starting at
    floor).
  - New `resize_large_payload_semaphore()` — same grow/shrink shape as
    the existing `resize_transfer_semaphore()`, but with its own lock
    (`_large_lane_lock`) and its own background-shrink thread, so a slow
    shrink of one pool never blocks a same-tick resize of the other.
    Never resizes to 0, same rule as the small pool.
- **`sync_engine/throttle_monitor.py`**
  - `HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD` import replaces the old local
    constant; `_select_active_baseline()` now calls `config.
    is_huge_payload()` — behavior unchanged, one fewer place the number
    could drift.
  - New `_derive_large_payload_pool_target()` — sizes
    `LARGE_PAYLOAD_SEMAPHORE` every tick using the same gate-chain shape
    5B introduced for `TRANSFER_SEMAPHORE`, with the bandwidth signal
    replaced by `BASELINE_MBPS_LARGE` (converted through the same
    `rate_to_lanes()` formula) and disk_io's lane count REUSED from the
    same tick's small-pool computation (both pools' transfers hit the
    same physical disk — no second, divergent disk_io reading). Draws a
    proportional slice of the tick's already-granted fleet lease rather
    than requesting a second, independent lease (judgment call — see the
    function's own docstring).
  - `_run_tick()`: `TRANSFER_SEMAPHORE`'s `local_derived`/`gate4`
    computation (5B) is **unchanged** — no edit to how the small-file
    pool is derived (guide 5C‑i.2 bullet 2). A proportional cap is
    applied to the *result* afterward: `admission_gate.safety_ceiling`
    (the physical, calibrated limit — not the gate's live AIMD value) is
    split into `large_share_ceiling` (`LARGE_PAYLOAD_POOL_RESERVE_PCT` of
    the ceiling) and `small_share_ceiling` (whatever's left). `gate4` is
    clamped to `small_share_ceiling`; `LARGE_PAYLOAD_SEMAPHORE`'s target
    is clamped to `large_share_ceiling`. By construction, `small_share_
    ceiling + large_share_ceiling` never exceeds `admission_ceiling`, so
    the two pools can never together exceed Gate 0's admission ceiling —
    guaranteed structurally, not by hoping both derivations stay small on
    any given tick.
- **`sync_engine/sync_ops.py`**
  - `_upload_file_chunks()`: the router. `is_huge_payload(total_chunks)`
    (computed once per upload, since `total_chunks` doesn't change over
    the transfer's life) selects `LARGE_PAYLOAD_SEMAPHORE` or
    `TRANSFER_SEMAPHORE`; the existing `with TRANSFER_SEMAPHORE:` block
    becomes `with transfer_pool:`. The huge-payload classifier now
    decides pool *acquisition*, not just which baseline applies to it
    (guide 5C‑i.2 bullet 1) — this is what makes the split structural.
  - `apply_ops.py` (download path) is unchanged — it never acquired
    `TRANSFER_SEMAPHORE` in the first place (confirmed by inspection
    before this release), so it has nothing to route; not in this
    sub-section's file list for that reason.
- **`tests/test_pool_split_section5c_i.py`** (new, 18 tests) — the shared
  classifier (relocation correctness, boundary inclusivity), the new
  pool's independent grow/shrink/never-zero behavior,
  `_derive_large_payload_pool_target()`'s bottleneck selection
  (baseline-derived, disk_io-reused, fleet-lease-proportional, and
  ceiling-capped cases), the proportional-cap invariant reproduced
  directly (never exceeds the admission ceiling even under adversarial
  raw demand; never starves either pool to 0), and the router's pool
  selection at and around the threshold.
- **`VERSION`** — bumped `25.5C‑ii` → `25.5C‑i`.

## What this does NOT do (scope discipline, guide 5C‑i.3)

- Does not change how `TRANSFER_SEMAPHORE`'s `local_derived`/`gate4` is
  *derived* (5B's min() chain is byte-for-byte unchanged) — only adds a
  cap applied to the result.
- Does not touch calibration.py — 5C‑ii already shipped
  `BASELINE_MBPS_LARGE` as a real, per-device number; this release only
  *consumes* it.
- Does not request a second, independent fleet lease for the
  large-payload pool (see `_derive_large_payload_pool_target()`'s
  docstring for the reasoning) and does not touch fleet_client.py.
- Does not add requeue logic or throughput-floor enforcement — that is
  5D. `ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT` stays `False`.
- Does not blend the files/hour and MB/s baselines, or the two pools'
  sizing formulas, into one number — the pool split makes the existing
  "never blend" caution (guide 4A.3, 5C‑ii) structural rather than just a
  naming convention.
- Re-verified: `tests/test_throttle_monitor_section4b.py`'s full 8-test
  suite (including test #1, small-file baseline, and test #3, mixed
  workload) still passes unmodified against this release (8/8), alongside
  every earlier section's regression suite (`test_gate_section2.py` 9/9,
  `test_calibration_section5a.py` 12/12, `test_units_section5b.py` 11/11,
  `test_calibration_section5c_ii.py` 10/10, `test_fleet_section3.py`
  15/15). Per 5C‑i.3, test #1 should also be re-confirmed on reference
  hardware before treating 5C as fully closed and moving to 5D — the
  suites above are the in-process logic proof, not a substitute for that
  real-hardware pass (same caveat `test_throttle_monitor_section4b.py`'s
  own module docstring already carries for tests 1/2/4/5).

## Section 5C — now fully shipped

With this release, both 5C‑ii (real baseline) and 5C‑i (dedicated pool)
are in: `BASELINE_MBPS_LARGE` is a real, per-device, freshly-calibrated-
and-rolling-corroborated number, and `LARGE_PAYLOAD_SEMAPHORE` is a
genuinely independent, proportionally-capped pool sized from it. Section
5C's original scope (as one bundled deliverable) is complete across the
two split releases. Next: 5D (per the split guide and this module's own
docstring — requeue/enforcement wiring).
