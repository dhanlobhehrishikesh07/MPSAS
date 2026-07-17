# MPSAS v25.7C — Exploratory Headroom Probe (anti-endogeneity) (3 of up to 3 of Section 7)

Companion: `MPSAS_Section7_Split_Developer_Guide.docx`, Section 7C.

Third and final sub-section of Section 7, layered on 7A+7B. Guide's own
framing: "optional but recommended" polish — belt-and-suspenders closure
of the same self-confirmation pattern 7A already fixed for the common
case, not a response to an observed real-hardware failure the way 7A/7B
were.

## The residual risk (not the primary bug)

A gate's AIMD `current_limit` only grows when a recent window is clean
AND full (guide 2.5). On a genuinely low-traffic device, it can take
longer to accumulate a full clean window than on a busier device —
mirroring, at a smaller scale, the exact self-confirming trap 7A fixed:
a passive estimator can't discover capacity it's never permitted to try
sooner just because traffic happens to be sparse.

## The fix

- **`sync_engine/config.py`** — three new constants, guide-specified
  verbatim (7C.2): `SMALL_POOL_PROBE_MULTIPLIER = 2`,
  `SMALL_POOL_PROBE_INTERVAL_TICKS = 12`, `SMALL_POOL_PROBE_MAX_ABS = 32`.
- **`sync_engine/throttle_monitor.py`** — new step 2c inside `_run_tick()`,
  after the 5C‑i proportional-cap clamp and before `_set_gate4_limit()`:
  - On a tick where `tick_num % SMALL_POOL_PROBE_INTERVAL_TICKS == 0` and
    fleet cooldown is NOT active (reuses step 1's existing
    `cooldown_active` signal — no new one), computes
    `probe_target = min(gate4 * SMALL_POOL_PROBE_MULTIPLIER,
    SMALL_POOL_PROBE_MAX_ABS, small_share_ceiling)`.
  - 5C‑i's proportional cap (`small_share_ceiling`) is never bypassed —
    it remains the hard wall exactly as the guide requires.
  - Single-tick trial only: affects what gets requested from
    `resize_transfer_semaphore()` for that tick alone. No gate's
    `current_limit` is touched, so the very next tick's `local_derived`
    is re-derived fresh from `_derive_small_pool_target()` (7A/7B,
    untouched by this change) as if the probe never happened. If the
    probed concurrency causes real trouble, the existing
    multiplicative-decrease (guide 2.5) fires on the very next
    `evaluate()` exactly as it would for organic traffic — the probe has
    no special protection.

### JUDGMENT CALL — no-op instead of a same-tick decrease

The guide's 7C.2 pseudocode applies `probe_target` unconditionally on a
scheduled tick. This implementation only applies it when
`probe_target > gate4` — on a tick where `small_share_ceiling` already
equals or sits below the current `gate4` (the pool is already at its
structural ceiling), the unconditional `min(...)` would silently return
`gate4` itself or something lower, i.e. a same-tick DECREASE disguised
as a "probe." That contradicts 7C.2's own stated intent ("try more,
observe") and 7C.3's "bounded blast radius" framing — a probe should
never itself be the thing that shrinks the pool. This changes no
behavior on the real path the guide's own worked examples describe
(`gate4` below its ceiling, with room to try more).

### CAUTION — what this does NOT change

Per the guide's own scoping: `gate.py`, `_derive_small_pool_target()`
(7A/7B), `bdp_lanes()`, the fleet lease, and `LARGE_PAYLOAD_SEMAPHORE`'s
derivation are all untouched. The probe never bypasses 5C‑i's
proportional cap or the fleet lease — it only ever tries a value the
pool could legitimately reach on its own, sooner.

## Tests

`tests/test_throttle_monitor_section7c.py` — 8/8 passing:

1. Probe does not fire off-schedule (any tick not a multiple of
   `SMALL_POOL_PROBE_INTERVAL_TICKS`).
2. Probe fires on a scheduled tick and at least doubles that tick's
   `gate4` relative to the immediately preceding tick's value.
3. Probe never exceeds `SMALL_POOL_PROBE_MAX_ABS`.
4. Probe never exceeds 5C‑i's `small_share_ceiling`, even when doubling
   would.
5. Probe does not fire while fleet cooldown is active.
6. Single-tick trial: the probe's inflated value does not leak into the
   next tick's `local_derived`/`gate4` — the next tick tracks admission's
   own organically-climbed `current_limit` instead.
7. Real trouble (a failing window) immediately after a probed tick still
   triggers the existing multiplicative-decrease exactly as it would for
   organic traffic — no special protection for probed concurrency.
8. A gate4 already at 5C‑i's ceiling produces a no-op probe, not a
   same-tick decrease (the judgment call above).

No regressions: the full existing suite (`test_gate_section2.py` 9/9,
`test_units_section5b_ii.py` 16/16, `test_gate_section6a.py` 5/5,
`test_throttle_monitor_section6b.py` 5/5, `test_pool_split_section5c_i.py`
18/18, `test_calibration_section5a.py` 12/12,
`test_calibration_section5c_ii.py` 10/10, `test_fleet_section3.py` 15/15,
`test_throttle_monitor_section4b.py` 8/8, `test_throttle_monitor_section7a.py`
6/6, `test_throttle_monitor_section7b.py` 11/11) still passes unchanged —
106/106 across those eleven suites, zero updates required by 7C (unlike
7B, which required updating 3 of 7A's own tests; 7C changes no existing
contract, only adds a new, schedule-gated code path).

## Real-hardware re-verification (non-negotiable, per guide §3) — NOT run yet

The guide's own §3 groups this checkpoint as "After 7A (+7B, +7C) ship" —
i.e. one real-hardware pass covering the whole Section 7 split now that
all three sub-sections are code-complete, not a separate gate after each
one individually. Before Section 7 is considered closed and 5D begins:

1. Re-run the 5C‑i Closure Checklist's test #1 (small-file baseline) and
   confirm `gate4` climbs past 1 within the AIMD window's normal cadence.
2. Grep the fresh log to confirm realized throughput lands inside the
   9,000–11,000 files/hour band.
3. Confirm `LARGE_PAYLOAD_SEMAPHORE`'s behavior is byte-for-byte
   unchanged from the pre-7A run.
4. Re-run the mixed scenario (small burst + concurrent large payload)
   and confirm neither pool starves the other.
5. 7B-specific: confirm `gate4` tracks `admission.current_limit` (not a
   lower, quiet `bandwidth`/`disk_io` number) on a clean run, and that a
   real bandwidth/disk_io degradation still pulls `gate4` down
   immediately.
6. 7C-specific: on a genuinely low-traffic real device, confirm the
   scheduled probe (visible in the log as
   `[ThrottleMonitor] small-pool headroom probe: X -> Y for this tick
   only`) fires roughly every `SMALL_POOL_PROBE_INTERVAL_TICKS` ticks,
   never exceeds `SMALL_POOL_PROBE_MAX_ABS` or the 5C‑i proportional cap,
   and that a probed tick followed by real trouble reverts through the
   existing decrease path exactly like organic trouble would.
7. Only then re-run the original 5C‑i Closure Checklist end-to-end for
   the 9,000–11,000 files/hour sign-off, and only then consider starting
   5D.
