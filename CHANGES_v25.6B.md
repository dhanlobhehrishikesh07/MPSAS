# MPSAS v25.6B — Direction-Agnostic Instrumentation & Active Probe (root-cause remediation, part 2 of 3 of Section 6)

Companion: `MPSAS_Section6_Split_Developer_Guide.docx`, Section 6B.

**5C is still NOT closed by this release.** This is the second of three
independent sub-sections (6A ✅, 6B ✅, 6C ⏳) required before the 5C‑i
Closure Checklist can be re-run. 6C has not shipped yet. Do not begin 5D.
Depends on 6A (already shipped, `CHANGES_v25.6A.md`) — this sub-section
reads `current_p95_latency_seconds()`'s new blended estimator.

## The bug

`throttle_monitor.py`'s "JUDGMENT CALL 2" routed 100% of an upload
chunk's full latency (network transit + local read/hash) into the
`bandwidth` Gate, and 100% of a download chunk's full latency (network
transit + local disk write) into the `disk_io` Gate — an all-or-nothing
split by **transfer direction**, not by which physical **resource** the
time was actually spent on.

On a receiver-heavy device (the reference-hardware run: almost entirely
downloads), real network-transit time was being measured on every
single chunk — but was being filed entirely under `disk_io`, where it's
indistinguishable from disk contention. The `bandwidth` Gate — meant to
represent "the network" — received real data only from the rare/absent
opposite-direction traffic: 4 samples across an entire ~19-minute
session. Combined with 6A's pre-fix quota-gated estimator, this froze
`current_p95_latency_seconds()` at the stale calibration bootstrap value
for 226 consecutive ticks, and `bdp_lanes()` stayed pinned near 0.635 —
gate4 floored the whole small-file pool at 1 permit for the entire run.

6A alone made the *estimator* less brittle; it did nothing to stop the
*starvation* that fed it bad input in the first place. This sub-section
closes that gap.

## The fix

- **`sync_engine/config.py`**
  - New `BANDWIDTH_PROBE_BLOB_KB = 64` — deliberately small (a keepalive,
    not a re-calibration).
  - New `BANDWIDTH_PROBE_INTERVAL_SECONDS = 60` — the bound on how stale
    the bandwidth Gate's live data can ever get.
  - New `EWMA_ALPHA_P95 = 0.15` — 6A's smoothing factor, promoted here as
    its single source of truth (unchanged value; relocation, not a
    retune). `calibration.py`'s Gate construction now passes this
    explicitly instead of relying on `gate.py`'s constructor default.

- **`sync_engine/gate.py`**
  - `Gate.__init__` gains `self.last_sample_monotonic = None`.
  - `record_sample()` now stamps `self.last_sample_monotonic =
    time.monotonic()` on every call — the staleness floor 6B.3's probe
    check reads. (Alongside 6A's additions, per the guide's own note that
    this belongs "alongside the 6A additions" in the same method.)

- **`sync_engine/sync_ops.py`** (upload path, `_upload_file_chunks`'s
  `upload_worker` closure)
  - Was: one `report_chunk_result("bandwidth", ...)` call per chunk,
    timing the entire local-read + hash + network-upload span together.
  - Now: local read/hash timed separately from the network upload.
    Network leg → `report_chunk_result("bandwidth", upload_ok,
    net_latency_ms)`. Local leg → `report_chunk_result("disk_io",
    upload_ok, local_latency_ms)` (guarded by `local_latency_ms > 0`).
    A local-read exception now reports its own `disk_io` failure sample
    instead of being folded into a single `bandwidth` failure.

- **`sync_engine/apply_ops.py`** (download path, `_download_file_chunks`'s
  `download_worker` closure)
  - Was: one `report_chunk_result("disk_io", ...)` call per chunk, timing
    network fetch + local write together — including "no Drive service"
    and hash-mismatch cases, which are network/data-integrity failures,
    not disk failures.
  - Now: network fetch timed and reported to `bandwidth` (covering "no
    Drive service", empty/failed download, and hash-mismatch — all
    genuinely network-side failures); local write timed and reported to
    `disk_io` separately, only once the network leg has already
    succeeded.

- **`sync_engine/calibration.py`**
  - New `measure_bandwidth_probe(blob_kb)` — a single-shot (not
    multi-trial) small blob upload+download round trip, reusing the same
    Drive-transfer mechanism as `_sample_bandwidth_baseline()` (guide
    2.4) rather than inventing a second code path. Returns `(ok,
    latency_ms)`; deliberately does not import `state.py` (calibration.py
    is a lower layer — see the existing layering comment at `state.py`'s
    `from . import calibration` site).
  - `Gate` construction in `run_startup_calibration()` now passes
    `ewma_alpha=EWMA_ALPHA_P95` explicitly for all three local gates.

- **`sync_engine/throttle_monitor.py`**
  - New `_fire_bandwidth_probe()`: calls `calibration.measure_bandwidth_
    probe(BANDWIDTH_PROBE_BLOB_KB)` and reports the result through the
    exact same `report_chunk_result("bandwidth", ...)` path real traffic
    uses — no separate code path to drift.
  - `_run_tick()`: immediately before the admission/bandwidth/disk_io
    evaluation loop (and only on non-cooldown ticks), checks
    `bandwidth_gate.last_sample_monotonic` against
    `BANDWIDTH_PROBE_INTERVAL_SECONDS` and fires the probe if the Gate
    has gone stale. Fired **outside** any semaphore acquisition — see
    caution below.

## Caution carried forward

Fire the keepalive probe outside `TRANSFER_SEMAPHORE` /
`LARGE_PAYLOAD_SEMAPHORE` acquisition — it must never consume a permit
from either pool, or a starved bandwidth Gate would make its own remedy
harder to schedule. Mirrors the existing rule that calibration itself
must not run under fleet load (guide 2.4's caution box). Verified by
`test_probe_does_not_touch_transfer_semaphore` below.

## Tests

`tests/test_throttle_monitor_section6b.py` — 5/5 passing, driving the
**real** `apply_ops._download_file_chunks` / `sync_ops._upload_file_chunks`
code paths with only Drive/Firebase calls monkeypatched out (same
simulation-harness convention as `test_throttle_monitor_section4b.py`):

1. Download-only workload feeds bandwidth — an all-download run now
   produces `bandwidth.samples_seen >= total_chunks`, not stuck at ~4
2. Upload-only workload feeds disk_io — symmetric case
3. Probe fires only when stale — recent-sample Gate never fires;
   Gate stale past `BANDWIDTH_PROBE_INTERVAL_SECONDS` (or never sampled)
   does
4. Probe doesn't touch either semaphore's acquire/release counters
5. Reference-hardware regression, end to end — re-simulating the exact
   all-download scenario now shows the bandwidth Gate accumulating real
   samples and the derived lane count (`bdp_lanes()`) climbing past the
   pre-6B floor of 1

No regressions: the full existing suite (`test_gate_section2.py` 9/9,
`test_units_section5b_ii.py` 16/16, `test_gate_section6a.py` 5/5,
`test_pool_split_section5c_i.py` 18/18, `test_calibration_section5a.py`
12/12, `test_calibration_section5c_ii.py` 10/10, `test_fleet_section3.py`
15/15) still passes unchanged.

## Explicitly NOT in this release

- **6C** (Bounded Retry / Circuit Breaker) — `apply_ops.py`'s
  `download_worker`/`_write_chunk_with_backoff` path still has no bound
  on retries against a missing local target. Independent of 6A/6B;
  unaffected by this change either way.
- **Real-hardware re-verification** — not run yet, and should not be,
  until 6A+6B+6C all ship together (Section 6 guide, Phase 4/5).
