# MPSAS v25.5A — Calibration Correctness (root-cause remediation, sub-section 1 of 6)

Companion: `MPSAS_Section5_RootCause_Developer_Guide.docx`, Section 5A.
Closes the audit findings behind the frozen AIMD gates: the
`bandwidth_floor = bandwidth_ceiling` / `disk_floor = disk_ceiling` bug and
the undersized calibration probe (audit item 4).

This is a **root-cause fix, not a per-gate patch**. It corrects the
calibration *pattern* so every gate it produces — today's three
(admission, bandwidth, disk_io) and any future one — gets a valid,
non-collapsed `[floor, ceiling]` range automatically, instead of hand-
picking a floor fraction for bandwidth and disk_io today and leaving the
same bug ready to reproduce itself the next time someone adds a gate.

## The bug

`Gate.evaluate()`'s decrease line is
`max(self.floor, self.current_limit * self.decrease_factor)`. Both the
bandwidth and disk_io gates were constructed with `floor` set equal to
`ceiling`. Since `current_limit` starts at `floor`, and `floor ==
ceiling`, `current_limit` could never exceed `ceiling` in the first
place — so the decrease clamp had nothing below it to fall to. The gate
was architecturally incapable of ever going below its own starting
point. The audit's 34 identical-value DECREASE warnings were the sensor
correctly detecting degradation and the gate structurally unable to act
on it — not a sensor bug.

Root cause, generalized: calibration captured a single "typical
achieved" statistic per resource (bandwidth: median of 3 trials;
disk_io: a single trial) and reused that one number for both bounds.
Any future gate built the same way reproduces this exact bug.

Separately (audit item 4): the bandwidth probe measured against a fixed
2MB blob while production code transfers 10MB (`CHUNK_SIZE`) chunks —
different TCP ramp-up and per-request-overhead profile, so the
calibrated number understated real achievable throughput.

## The fix

- **`sync_engine/calibration.py`**
  - New `derive_floor(samples, ceiling, gate_decrease_factor)`: computes
    a gate's floor from real observed variance (the minimum trial
    actually measured) clamped to the structural invariant
    `floor <= ceiling * decrease_factor`. Never reuses the ceiling.
  - New `DEFAULT_GATE_DECREASE_FACTOR = 0.5`, matching `gate.Gate.__init__`'s
    own default (calibration.py doesn't override `decrease_factor` when
    constructing gates) — verified by a unit test that reads it back out
    of `Gate.__init__`'s own signature so the two can't silently drift.
  - `_sample_bandwidth_baseline()`: now returns the full sample list for
    both directions (not just the median), so `derive_floor()` has real
    variance to work with. Blob size now comes from `_calibration_blob_mb()`
    (tracks `CHUNK_SIZE`) instead of a fixed 2MB constant. Trial count is
    now confidence-based — `MIN_CALIBRATION_TRIALS` (3, same floor as
    before) up to `MAX_CALIBRATION_TRIALS` (7), stopping early once the
    coefficient of variation across samples is low enough
    (`CALIBRATION_CV_THRESHOLD = 0.15`) — instead of a fixed 3.
  - `_sample_disk_baseline()`: brought up to the same multi-trial,
    confidence-based pattern bandwidth already used. Previously ran
    exactly one trial — there was no median and no variance to derive a
    floor from at all, which is why disk was the more severe half of
    this bug. Now returns `(write_median, write_samples, read_median)`.
  - `run_startup_calibration()`: `bandwidth_floor` and `disk_floor` are
    now computed via `derive_floor()` against the samples from whichever
    direction is the actual bottleneck (matching the direction
    `compute_bandwidth_ceiling()` itself already picks). `admission_floor`
    is untouched — it already came from a different formula
    (`min(admission_ceiling, max(1.0, LOGICAL_CORES))`) and the audit
    confirmed it was the one gate that actually had room to move. The
    `raw` diagnostics dict gains trial-count and blob-size fields for
    5F's re-run comparison.
- **`tests/test_calibration_section5a.py`** (new) — unit tests for
  `derive_floor()`, `_confidence_met()`, `_calibration_blob_mb()`, a
  direct regression test proving a `Gate` built the new way can actually
  decrease below its starting `current_limit` (the exact failure mode
  this section closes), and a real (no-Drive, local-disk-only) run of
  `_sample_disk_baseline()` confirming the multi-trial protocol produces
  a genuine sample list.
- **`VERSION`** — bumped `25.4E` → `25.5A`.

## What this does NOT do (scope discipline, guide 5A.4)

- Does **not** touch any `safety_ceiling` formula
  (`compute_admission_ceiling` / `compute_bandwidth_ceiling` /
  `compute_disk_ceiling`) — all three are byte-for-byte unchanged. The
  AIMD climb toward the ceiling, and therefore peak achievable
  throughput, is unaffected by this release.
- Does **not** touch `throttle_monitor.py` or `transfer.py` — the units
  bug in `_run_tick()`'s `min(local_limits)` is Section 5B, which
  specifically depends on this section's corrected floors existing
  first (see interconnection notes below).
- Does **not** flip `ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT` — still `False`
  (5D).
- Does **not** set `BASELINE_MBPS_LARGE` — still `None` (5C).
- Does **not** touch `fleet_client.py`'s quota constants (5E).
- Confirm in 5F's re-run: floors moving should not, by itself, move the
  9,000–11,000 files/hour baseline on healthy hardware — only behavior
  under real degradation should change.

## Verification run in this environment

```
$ python3 tests/test_gate_section2.py            # 9/9 passed  (no regression)
$ python3 tests/test_calibration_section5a.py     # 12/12 passed (new)
$ python3 tests/test_fleet_section3.py            # 15/15 passed (no regression)
$ python3 tests/test_throttle_monitor_section4b.py # 8/8 passed  (no regression)
```

No existing test needed modification — 5A only changes how floors are
computed, and nothing in the existing suites constructs a bandwidth or
disk_io gate through `run_startup_calibration()` directly with real
Drive/hardware calls (those are integration-level, per `CAUTION_
REFERENCE.md` rule #11, and remain a manual step).

---

## Interconnection / interoperability notes for Sections 5B–5F

These are the concrete hooks 5A now exposes so later sections don't have
to re-derive anything from scratch, plus the assumptions later sections
are relying on that must not silently break.

1. **5B (Units Correctness & Lane Derivation) depends on this section's
   corrected floors, not on any new interface.** 5B's `rate_to_lanes()`
   consumes `Gate.evaluate()`'s *output* (a corrected `current_limit`),
   which is only meaningful once DECREASE can actually move it — that's
   what 5A guarantees. No new function signature is required between the
   two; 5B just needs 5A merged first, which it now is.

2. **`derive_floor()` is intentionally resource-agnostic.** It lives in
   `calibration.py` and takes `(samples, ceiling, gate_decrease_factor)`
   with no bandwidth- or disk-specific logic inside it. If 5C's
   large-payload calibration (`BASELINE_MBPS_LARGE`, per-device,
   real-measured) or 5E's worker-footprint measurement need a floor
   derived the same way, call `derive_floor()` directly rather than
   reimplementing the invariant — that's the whole point of pulling it
   out as a standalone function instead of inlining it into
   `run_startup_calibration()`.

3. **`_calibration_blob_mb()` and the confidence-based trial protocol
   (`MIN_CALIBRATION_TRIALS` / `MAX_CALIBRATION_TRIALS` /
   `CALIBRATION_CV_THRESHOLD` / `_confidence_met()`) are reusable as-is.**
   5C's real per-device `BASELINE_MBPS_LARGE` calibration (5C.3: "measure
   it, fresh, at every calibration, the same way 5A already measures
   bandwidth") should call these same helpers against large-payload-sized
   transfers rather than inventing a second trial-count/confidence
   scheme — two different calibration protocols in the same file would
   be exactly the kind of inconsistency this whole guide exists to
   eliminate.

4. **`DEFAULT_GATE_DECREASE_FACTOR` must be kept in sync with `gate.Gate`'s
   own default (and with any per-gate override) by whoever adds a new
   gate later.** `test_derive_floor_matches_gate_default_decrease_factor_constant`
   is a canary for this — if a future section changes `Gate.__init__`'s
   default `decrease_factor` without updating this constant (or without
   passing the gate's real `decrease_factor` into `derive_floor()`
   explicitly), that test will fail loudly instead of silently floor-ing
   a gate against the wrong invariant.

5. **The `raw` diagnostics dict from `run_startup_calibration()` now
   carries `bandwidth_upload_trials`, `bandwidth_download_trials`,
   `disk_write_trials`, and `calibration_blob_mb`.** 5F's shadow-mode
   re-run and non-regression checks (5F.2/5F.4) should log these
   alongside floor/ceiling values — a device that needed
   `MAX_CALIBRATION_TRIALS` every run (never converging under the CV
   threshold) is a signal worth surfacing before that device goes live,
   distinct from a device that's simply slow.

6. **Nothing in 5A changed `Gate`'s constructor signature or
   `evaluate()`'s contract.** 5B/5C/5D/5E/5F can continue to treat `Gate`
   exactly as Sections 1–4 documented it — only the *values* fed into
   `floor=` at construction time changed, not the shape of the object.

7. **CHUNK_SIZE coupling is now real, not just documented.** Because
   `_calibration_blob_mb()` derives from `sync_engine.config.CHUNK_SIZE`
   directly, any future section (or a future `CHUNK_SIZE` tuning pass)
   that changes `CHUNK_SIZE` automatically changes the bandwidth probe
   size too — which is correct, but per the 5F consolidated caution
   reference this should always be treated as a forced recalibration,
   not something to tune independently. Flag this explicitly in any
   future `CHANGES_v25.x.md` entry that touches `CHUNK_SIZE`.

8. **Disk calibration now costs more startup time than before** (up to
   `MAX_CALIBRATION_TRIALS` × `DISK_TEST_MB` writes+reads instead of one).
   5F's rollout sequence, which already checks non-regression before
   every step, should include startup-time itself as one of the
   things it watches — the guide's own 5A.2 caution box already flags
   this trade-off ("more confidence costs startup time; do not raise
   [`MAX_CALIBRATION_TRIALS`] past a real device's boot budget without
   checking with whoever owns deployment timing").
