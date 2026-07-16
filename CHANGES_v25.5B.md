# MPSAS v25.5B — Units Correctness & Lane Derivation (root-cause remediation, sub-section 2 of 6)

Companion: `MPSAS_Section5_RootCause_Developer_Guide.docx`, Section 5B.
Depends on v25.5A's corrected floors (bandwidth/disk_io gates can now
actually decrease) — this section does not re-touch calibration.py.

## The bug

`sync_engine/throttle_monitor.py`'s `_run_tick()` built:

```python
local_limits = [admission.evaluate(), bandwidth.evaluate(), disk_io.evaluate()]
local_derived = min(local_limits)
```

`admission.evaluate()` is a **count** ("how many workers can run").
`bandwidth.evaluate()` is Mbps — a **rate**. `disk_io.evaluate()` is MB/s
— a **different rate**. `min()` was comparing three different kinds of
number as if they were the same unit. The result (`6`) looked plausible
purely by coincidence: a real link measured at 0.8 MB/s and a units error
produced a number in the same rough range a sane lane count would be.
Change the link speed and the coincidence stops holding — nothing in the
old code was actually computing a lane count from bandwidth or disk_io in
the first place.

## The fix

- **`sync_engine/gate.py`**
  - New `rate_to_lanes(rate_value, unit, target_seconds, bytes_per_chunk)`:
    the single, reusable, hardware/network-independent conversion —
    `lanes = bytes_per_sec * target_seconds / bytes_per_chunk`. Accepts an
    explicit unit whitelist (`RATE_UNIT_MBPS`, `RATE_UNIT_MB_PER_SEC`) so a
    typo'd unit raises `ValueError` at the call site instead of silently
    producing a wrong lane count. Both unit conversions use the same
    binary-MB (`1024*1024`) byte definition `calibration.py`'s own samples
    already use, so a lane count derived here stays internally consistent
    with the numbers that fed it. Bad runtime inputs (negative rate,
    non-positive target/chunk size) log a warning and return `0.0` rather
    than raising or crashing a monitor tick.
- **`sync_engine/config.py`**
  - New `target_seconds_per_chunk(latency_threshold_ms, margin=TARGET_CHUNK_LATENCY_MARGIN)`:
    the one place that derives how long a chunk transfer should target,
    **from that gate's own `latency_threshold_ms`** — never picked
    independently, so the lane formula and the same gate's AIMD DECREASE
    check can't drift apart and start oscillating against each other.
    `TARGET_CHUNK_LATENCY_MARGIN = 0.7` is deliberate headroom below the
    gate's actual trip point, not a second threshold.
- **`sync_engine/throttle_monitor.py`**
  - `_run_tick()`'s local-gate loop now builds
    `local_limits_as_lane_counts` (renamed from `local_limits`
    deliberately — see caution #105 below) instead of a bare `min()` of
    mixed units. `admission`'s raw value is appended unchanged (it's
    already a count); `bandwidth`/`disk_io` are routed through
    `rate_to_lanes()` first, using `target_seconds_per_chunk(gate.
    latency_threshold_ms)` and `config.CHUNK_SIZE` (the actual chunk size
    production code uses). Lanes are recomputed from the *current* tick's
    gate reading every time — never cached from calibration time.
- **`tests/test_units_section5b.py`** (new) — unit tests for
  `target_seconds_per_chunk()` and `rate_to_lanes()` (unit conversion
  correctness, linear/inverse scaling, bad-input handling, unknown-unit
  rejection), plus a direct regression test proving the same raw numbers
  that used to produce a coincidentally-plausible `min()` under the old
  units bug now correctly identify bandwidth as the true bottleneck once
  converted to lanes.
- **`VERSION`** — bumped `25.5A` → `25.5B`.

## What this does NOT do (scope discipline, guide 5B.5)

- Does **not** touch `calibration.py` or any floor/ceiling formula (5A,
  already shipped and unaffected).
- Does **not** add the dedicated large-payload pool, `BASELINE_MBPS_LARGE`,
  or chunk-size adaptation for slow links — that structural option is
  explicitly flagged in the guide (5B.4) and folded into **5C**.
- Does **not** add requeue or throughput-floor enforcement (5D) or touch
  `fleet_client.py`'s quota constants (5E).
- Does **not** change any `safety_ceiling` or `floor` value — Gate 4's
  *derivation* from the three local readings changes; the readings
  themselves (and how they're calibrated) do not.
- Per guide 5B.5 / 5F caution #108: `admission`'s exclusion from
  `rate_to_lanes()` is intentional and permanent, not a placeholder —
  **do not "fix" this later** by converting it too.

## Verification run in this environment

```
$ python3 tests/test_gate_section2.py             # 9/9 passed  (no regression)
$ python3 tests/test_calibration_section5a.py      # 12/12 passed (no regression)
$ python3 tests/test_fleet_section3.py             # 15/15 passed (no regression)
$ python3 tests/test_throttle_monitor_section4b.py # 8/8 passed  (no regression)
$ python3 tests/test_units_section5b.py            # 11/11 passed (new)
```

No existing test needed modification. `test_throttle_monitor_section4b.py`'s
scenarios exercise `_run_tick()`'s overall shape (semaphore resize, fleet
lease, cooldown handling) rather than asserting on the internal
`local_limits`/`local_limits_as_lane_counts` variable directly, so the
rename and the unit conversion inside the loop didn't require touching
that suite — a signal that the fix is contained to the intended surface.

---

## Interconnection / interoperability notes for Sections 5C–5F

These are the concrete hooks 5B now exposes so later sections don't have
to re-derive anything from scratch, plus the assumptions later sections
are relying on that must not silently break.

1. **5C's dedicated `LARGE_PAYLOAD_SEMAPHORE` must be sized through the
   same `rate_to_lanes()` / `target_seconds_per_chunk()` pair, not a new
   formula.** The guide's own 5B.4 note ("a deeper structural option...
   folded into 5C's dedicated large-payload lane") means 5C's pool sizing
   is a *second call site* for these two functions, evaluated against
   large-payload calibration numbers (5C.3) — not a reason to write a
   second conversion formula. If 5C needs a different `bytes_per_chunk`
   for large-payload transfers (e.g. an adapted, larger chunk size per
   5B.4's "shrink chunk size for large files" direction), pass that
   explicitly as `rate_to_lanes()`'s `bytes_per_chunk` argument — the
   function already takes it as a parameter for exactly this reason,
   rather than hardcoding `config.CHUNK_SIZE` internally.

2. **`rate_to_lanes()` is intentionally resource- and gate-agnostic.** It
   takes `(rate_value, unit, target_seconds, bytes_per_chunk)` with no
   bandwidth- or disk-specific logic inside it — the same reason
   `derive_floor()` (5A) took `(samples, ceiling, gate_decrease_factor)`
   generically. A hypothetical future Gate 5 that reports a rate (not a
   count) gets a correct lane conversion for free by calling this
   function with its own unit and chunk size — it does not need a new
   `rate_to_X()` variant.

3. **The `RATE_UNIT_MBPS` / `RATE_UNIT_MB_PER_SEC` whitelist in `gate.py`
   is the single source of truth for which units this system understands.**
   If 5C's large-payload calibration measures throughput in a differently
   scaled unit, add a new `RATE_UNIT_*` constant to that whitelist (and its
   conversion branch in `rate_to_lanes()`) rather than converting units
   ad-hoc at the call site — the whole point of the whitelist is that a
   typo'd or invented unit fails loudly (`ValueError`) instead of silently
   miscomputing lanes, and that guarantee only holds if every unit a
   caller might pass is actually registered here.

4. **`target_seconds_per_chunk()` takes `latency_threshold_ms` as an
   explicit parameter, never a global, specifically so 5C/5E's gates
   (if constructed with a non-default `latency_threshold_ms`) keep working
   correctly.** Any future gate — including 5C's large-payload-specific
   gate, if one is added — must pass **its own** `.latency_threshold_ms`
   into this function, exactly the same discipline 5A's `derive_floor()`
   established for `gate_decrease_factor`. Do not introduce a second,
   hardcoded "target seconds" constant anywhere else in the codebase.

5. **`local_limits_as_lane_counts` (throttle_monitor.py) is the naming
   convention 5F's consolidated caution reference (#105) requires going
   forward:** any future gate added to `_run_tick()`'s loop that reports a
   rate must be run through `rate_to_lanes()` before joining this list;
   any gate that reports a count (like `admission`) must not be. Anyone
   extending this loop for 5C/5D should keep the receiving variable name
   explicit for the same reason it was renamed here — so a future edit
   that skips conversion looks wrong on sight, not just "differently
   named."

6. **Nothing in 5B changed `Gate`'s constructor signature, `evaluate()`'s
   contract, or `calibration.py`'s floor/ceiling formulas.** 5C/5D/5E/5F
   can continue to treat `Gate` and `calibration.py` exactly as 5A left
   them — 5B only changed how three already-existing gate readings are
   *combined* in `throttle_monitor.py`, not what any gate produces or how
   it's calibrated.

7. **This section deliberately does NOT implement the chunk-size
   adaptation direction flagged in 5B.4** ("shrink chunk size for large
   files on slow links, instead of shrinking lane count"). That remains
   fully open for 5C — `rate_to_lanes()`'s `bytes_per_chunk` parameter is
   already shaped to accept a per-workload chunk size once 5C decides what
   that adapted size should be; no rework of this function is anticipated,
   only a new call site with a different argument.

8. **5F's shadow-mode re-run and non-regression checks (5F.2/5F.4) should
   log the derived `local_limits_as_lane_counts` per-gate breakdown, not
   just the final `local_derived` min.** A device where `bandwidth` is
   now correctly identified as the bottleneck (as opposed to the old
   units bug's coincidental result) is exactly the kind of before/after
   signal 5F's re-run is supposed to surface — this section changes the
   actual lane count Gate 4 produces, and 5F must verify small-file
   throughput does not drop as a side effect (5B.5).
