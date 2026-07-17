# MPSAS v25.6A — EWMA Confidence-Weighted P95 Estimator (root-cause remediation, part 1 of 3 of Section 6)

Companion: `MPSAS_Section6_Split_Developer_Guide.docx`, Section 6A.

**5C is NOT closed by this release.** This is the first of three
independent sub-sections (6A, 6B, 6C) required before the 5C‑i Closure
Checklist can be re-run. 6B and 6C have not shipped yet. Do not begin
5D.

## The bug

`gate.py`'s `evaluate()` only assigned `self.p95_latency_ms` after the
window-not-full early return, so `current_p95_latency_seconds()` had an
all-or-nothing handover: 0% trust in real data below `window.maxlen`
samples (however close — even 19/20), 100% trust at exactly
`window.maxlen`. A gate that never fills its window contributes *zero*
live information, indistinguishable from a gate with 0 real samples
ever.

On the reference-hardware run this was not a corner case: the bandwidth
Gate received only 4 `record_sample()` calls across an entire ~19-minute
session (because that session's real workload was almost entirely
downloads, and `throttle_monitor.py`'s directional routing sent all of
that data to `disk_io` instead — the 6B bug). `current_p95_latency_seconds()`
returned the exact same stale calibration bootstrap value (6.063s) for
226 consecutive ticks, `bdp_lanes()` stayed pinned near 0.635, and gate4
floored the entire small-file pool at 1 permit for the whole run.

This is the same failure mode as pre-1988 TCP RTT estimation — quota-gated
trust in real data, no bound on how long the quota can go unmet. Fixed
here the same way Jacobson & Karels fixed it: replace the quota gate with
a continuously-blending exponentially-weighted moving average whose old
(bootstrap) estimate's influence decays geometrically with every sample,
never falling off a cliff.

## The fix

- **`sync_engine/gate.py`**
  - `Gate.__init__` gains `ewma_alpha` (default `0.15`) as an explicit
    constructor parameter, and three new instance fields alongside the
    existing bootstrap fields: `ewma_p95_seconds` (live EWMA, `None`
    until the first sample), `ewma_alpha`, `samples_seen` (total
    `record_sample()` calls ever — **not** bounded by `window.maxlen`,
    unlike the windowed history).
  - `record_sample()` now updates the EWMA unconditionally on every
    call, independent of window fullness: first sample seeds
    `ewma_p95_seconds` directly; every subsequent sample applies
    `ewma_p95_seconds += ewma_alpha * (sample_seconds - ewma_p95_seconds)`.
    The existing windowed-history append (`self.window.append(...)`) is
    untouched — this is additive, not a replacement of the 5B‑ii/2.5
    window.
  - `current_p95_latency_seconds()` is replaced entirely:
    - Full window (`len(window) == window.maxlen`) → unchanged from
      5B‑ii: exact rolling percentile.
    - No real samples yet (`ewma_p95_seconds is None`) → unchanged
      fallback: bootstrap value.
    - Real samples present but window not full, and no bootstrap
      available → the live EWMA directly (no crash on `None`).
    - Real samples present but window not full, bootstrap available →
      geometric blend: `seed_weight = (1 - ewma_alpha) ** samples_seen`,
      `blended = seed_weight * bootstrap + (1 - seed_weight) * ewma`.
  - `evaluate()`'s own AIMD window logic (2.5's "hold steady until
    window full" rule for increase/decrease decisions) is **untouched**
    — this fix only changes what `bdp_lanes()` callers read via
    `current_p95_latency_seconds()`, not the gate's own admit/throttle
    decision.

## Why this is provably correct (6A.3)

- **Continuity** — `seed_weight(n) = (1-α)^n` is smooth and strictly
  decreasing for `α∈(0,1)`; no threshold, no discontinuity at `n=20` or
  anywhere else. At `n=0`, `seed_weight=1` (matches pre-fix cold-start
  behavior exactly).
- **Guaranteed convergence** — `(1-α)^n → 0` as `n→∞` for any
  `α∈(0,1)`, regardless of how slowly samples arrive. There is no
  minimum sample count required for progress; every single sample moves
  `seed_weight` measurably. The estimator can never get permanently
  stuck on the bootstrap value the way the quota-gated version did.
- **Bounded lag, closed form** — with the default `α=0.15`,
  `seed_weight` is `0.85^n`: 50% decayed by `n≈4`, 90% by `n≈14`, 99% by
  `n≈28`. Mirrors Jacobson-Karels' own `α=1/8=0.125` choice for TCP
  SRTT, for the same reason (fast enough to track real conditions, slow
  enough that one noisy sample can't swing the estimate).
- **No regression on the full-window case** — once the window fills,
  behavior is byte-for-byte identical to 5B‑ii's rolling percentile. 6A
  only changes behavior in the previously-undefined 1..(maxlen-1)-sample
  gap, which used to silently mean "use the stale bootstrap," full stop.
- **Failure mode eliminated** — the specific real-hardware failure (4
  samples in 19 minutes, p95 frozen at exactly the bootstrap value for
  226 consecutive ticks) is structurally impossible after this fix: by
  sample 4, `seed_weight ≈ 0.85^4 ≈ 0.52`, so the estimate is already
  materially different from the raw bootstrap value, and keeps moving
  with every subsequent sample no matter how sparse they are.

## Caution carried forward

`ewma_alpha` is a tuning knob, not a per-device calibration value —
unlike `floor`/`safety_ceiling` (device-calibrated, guide 2.4), it is a
fixed constant shared across all devices controlling how fast the
estimator trusts new evidence, not what the evidence says. Do not derive
it from calibration. `0.15` is the default (same status as TCP's
`α=1/8`); a future `EWMA_ALPHA_P95` config constant is introduced in 6B.

## Tests

`tests/test_gate_section6a.py` — 5/5 passing:

1. Zero-sample cold start → returns exactly `bootstrap_p95_latency_seconds`
2. Convergence monotonicity → `seed_weight` strictly decreases every
   call; blended value moves monotonically toward the sample value,
   never oscillates away from it
3. Sparse-sample regression (the actual bug) → 4 samples over simulated
   real time, stale bootstrap seed → blended p95 differs from raw
   bootstrap by >40%
4. Full-window fallback unchanged → matches pre-6A rolling-percentile
   value to within floating-point tolerance
5. No bootstrap available → `samples_seen>0`,
   `bootstrap_p95_latency_seconds=None` → returns `ewma_p95_seconds`
   directly, never crashes on the `None`

No regressions: `tests/test_gate_section2.py` (9/9) and
`tests/test_units_section5b_ii.py` (16/16) still pass unchanged against
the updated `gate.py`.

## Explicitly NOT in this release

- **6B** (Direction-Agnostic Instrumentation & Active Probe) —
  `throttle_monitor.py`'s directional routing bug (JUDGMENT CALL 2) is
  still present. 6A alone makes a stuck estimator less stuck; it does
  not stop the bandwidth Gate from being starved of samples in the
  first place. Do not expect the reference-hardware regression (gate4
  floored at 1) to be fixed until 6B ships.
- **6C** (Bounded Retry / Circuit Breaker) — `apply_ops.py`'s
  `download_worker` still has no bound on retries against a missing
  local target. Independent of 6A; unaffected by this change either
  way.
- **Real-hardware re-verification** — not run yet, and should not be,
  until 6A+6B+6C all ship together (Section 6 guide, Phase 4/5).
