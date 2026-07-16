# MPSAS v25.5C‑ii — Real Baseline & Rolling Corroboration (root-cause remediation, part 1 of 5C)

Companion: `MPSAS_Section5C_Split_Developer_Guide.docx`, Section 5C‑ii.
Build order note from that guide: 5C was originally written as one
deliverable with the dedicated-pool fix (5C‑i) before the baseline fix
(5C‑ii), but the pool-sizing logic in 5C‑i actually *consumes*
`BASELINE_MBPS_LARGE`'s output number — so this ships first. 5C‑i is not
part of this release.

## The bug

`BASELINE_MBPS_LARGE = None` meant `check_mbps_floor()`'s huge-payload
branch of the throughput-floor safety net returned "not triggered"
unconditionally — not because nothing was wrong, but because there was
no number to compare a live reading against. The branch was coded and
wired; it was structurally incapable of ever firing.

The naive fix — hardcode the one figure a past test run happened to
observe (2.45–4.59 MB/s) — would be worse than the `None` it replaces:
that number is specific to the network and hardware that one run
happened on. It would false-positive on a slower connection and
false-negative on a faster one the moment conditions differ. The gap was
the absence of a per-device measurement, not the absence of a constant.

## The fix

- **`sync_engine/config.py`**
  - New `LARGE_PAYLOAD_CALIBRATION_CHUNKS` (5) / `LARGE_PAYLOAD_CALIBRATION_MB`
    (derived from `CHUNK_SIZE`, same "track CHUNK_SIZE, not a second
    hardcoded constant" fix 5A.3 already applied to the bandwidth probe —
    applied here to the huge-payload probe instead of inventing a new
    convention).
  - New `ROLLING_LARGE_BASELINE_WINDOW_SECONDS` (45 minutes — the
    midpoint of the guide's stated 30–60 minute range).
- **`sync_engine/calibration.py`**
  - New `_sample_large_payload_baseline()`: measures real sustained
    large-transfer throughput at calibration time using the exact same
    confidence-based multi-trial protocol (`_confidence_met()`,
    `MIN_CALIBRATION_TRIALS`/`MAX_CALIBRATION_TRIALS`,
    `CALIBRATION_CV_THRESHOLD`) 5A already introduced for
    bandwidth/disk — the only difference is the blob size
    (`LARGE_PAYLOAD_CALIBRATION_MB`, several chunks, vs one chunk for the
    small-file-shaped bandwidth probe) and the unit (MB/s, matching what
    `throttle_monitor._rolling_window_stats()` actually produces, not the
    Mbps the bandwidth probe uses).
  - New `derive_large_payload_baseline()`: reuses `derive_floor()` (5A.2)
    rather than a new formula — picks the bottleneck direction (same
    logic `compute_bandwidth_ceiling()` already uses), takes its median
    as an informal ceiling, derives a conservative floor from real
    observed variance. Returns `None` (never `0.0`) when no samples exist
    in either direction.
  - `run_startup_calibration()`: now also runs the large-payload probe and
    surfaces `baseline_mbps_large` as its own top-level result key (not a
    `Gate` object — 5C‑i is what turns this into one) alongside `raw`
    diagnostics (`large_payload_upload_trials`,
    `large_payload_download_trials`, `large_payload_calibration_mb`).
- **`sync_engine/state.py`**
  - New `LOCAL_BASELINE_MBPS_LARGE` / `get_local_baseline_mbps_large()`,
    populated by `initialize_local_gates()` alongside `LOCAL_GATES` —
    same integration point, same reason (state.py is the layer boundary
    between calibration.py's L1 output and throttle_monitor.py's L4
    consumption). **Not** in the 5C‑ii guide's own per-session file list
    (which only names calibration.py/config.py/throttle_monitor.py
    read-only) — flagged as a judgment call in the code, made necessary
    because `BASELINE_MBPS_LARGE` cannot reach throttle_monitor.py
    without crossing that layer boundary somewhere.
- **`sync_engine/throttle_monitor.py`**
  - The permanent `BASELINE_MBPS_LARGE = None` module constant is
    removed. New `_current_baseline_mbps_large()` combines
    `state.get_local_baseline_mbps_large()` (fresh, recomputed every
    calibration pass, never carried over from a previous boot) with a
    rolling learned baseline (`_rolling_window_stats()` called with
    `ROLLING_LARGE_BASELINE_WINDOW_SECONDS` instead of the 30s tick
    window — no second rolling mechanism built) and returns whichever of
    the two is lower ("more conservative", this codebase's consistent
    meaning of that word).
  - `check_mbps_floor()` now takes `baseline_mbps_large` as a parameter
    instead of reading the module global directly — same
    not-triggered/counter-unchanged behavior as before when no baseline
    is available yet.
  - **Deliberately unchanged**: `local_derived`, `gate4`,
    `resize_transfer_semaphore()`, and every lane/semaphore computation in
    `_run_tick()`. This section's throttle_monitor.py edit is scoped
    strictly to making the throughput-floor comparison value real; no
    pool/concurrency sizing logic was touched.
- **`tests/test_calibration_section5c_ii.py`** (new) — unit tests for
  `derive_large_payload_baseline()` (bottleneck selection, `None` on empty
  input, one-sided data), the two new config constants' shape, and
  `_current_baseline_mbps_large()`/`check_mbps_floor()`'s
  fresh-vs-rolling combination logic including the "rolling reading of
  exactly `0.0` means no traffic yet, not a real sample" edge case.
- **`VERSION`** — bumped `25.5B` → `25.5C‑ii`.

## What this does NOT do (scope discipline, guide 5C‑ii.3)

- Does not touch `TRANSFER_SEMAPHORE`, `LARGE_PAYLOAD_SEMAPHORE` (doesn't
  exist yet), or any concurrency/lane-count logic — this cannot, by
  itself, change the 9,000–11,000 files/hour small-file baseline or peak
  throughput. Re-verified: `tests/test_units_section5b.py` and
  `tests/test_calibration_section5a.py` both still pass unmodified
  against this release (11/11 and 12/12).
- Does not wire `BASELINE_MBPS_LARGE` into any semaphore or pool sizing —
  that consumption is 5C‑i, which ships next and needs this release's
  real number as input rather than a `None` placeholder.
- Does not blend the files/hour and MB/s baselines into one number — the
  two are still checked and reset independently in `_monitor_loop()`.
- Does not hardcode `BASELINE_MBPS_LARGE` from any single past run's
  numbers — always derived fresh, per device, at calibration, corroborated
  by real rolling traffic.

## Interconnection notes for 5C‑i

5C‑i's dedicated-pool work needs, from this release:

- `state.get_local_baseline_mbps_large()` — the fresh per-device reading,
  if 5C‑i's pool sizing wants the same-conservatism combination this
  release already computes rather than reimplementing it.
- `throttle_monitor._current_baseline_mbps_large()` — the live, combined
  value, if 5C‑i sizes `LARGE_PAYLOAD_SEMAPHORE` from the same number
  `check_mbps_floor()` uses (recommended, so the pool's target and the
  safety net's trip point never disagree about what "the baseline" is).
