# MPSAS v25.7B — Bandwidth/Disk_io as Brakes, Not Meters (2 of up to 3 of Section 7)

Companion: `MPSAS_Section7_Split_Developer_Guide.docx`, Section 7B.

This is the second sub-section of Section 7, built directly on 7A
(v25.7A). 7A fixed the primary real-hardware failure (gate4 pinned at 1
permit for 61/61 ticks) by reading each local gate's own AIMD
`current_limit` instead of a passive `bdp_lanes()` byte calculation. 7B
closes a subtler, one-level-deeper version of the same class of bug that
7A's own plain `min()` left in place.

## The bug

After 7A, `admission`/`bandwidth`/`disk_io`'s `current_limit` values
jointly drove `gate4` via `min(...)`. That is correct on the axis 7A
fixed (no more raw bytes-in-flight number), but it re-introduces a unit
mismatch one layer down: `bandwidth`/`disk_io`'s AIMD windows still
evaluate "clean" vs. "trouble" using guide 2.5's byte-oriented signals
(`failures`, `p95` vs. `latency_threshold_ms`), tuned around
large-payload-style traffic. A `bandwidth` or `disk_io` gate that is
perfectly healthy but simply hasn't climbed far yet — for reasons that
have nothing to do with small-file throughput health — could still
silently cap `gate4` below what `admission` (the only gate actually
calibrated against the files/hour baseline, guide 2.3) has itself earned
through its own clean AIMD windows. Less catastrophic than 7A's pre-fix
floor-at-1, but the same underlying pattern: an unrelated gate's
independent ceiling silently overriding the one gate that's actually
calibrated for the job.

## The fix

- **`sync_engine/gate.py`**
  - `Gate.__init__` gains `self._last_evaluate_was_decrease = False`,
    initialized once at construction.
  - `Gate.evaluate()` sets that flag to `True` on the existing decrease
    branch and `False` on the existing clean/increase branch — no new
    condition, just recording the outcome of the condition that already
    existed.
  - New method `Gate.in_decrease_state() -> bool` — a one-line accessor
    returning that flag. Not a new computation: it exposes the same
    `failures >= 2 or p95 > latency_threshold_ms` outcome `evaluate()`
    already computes internally on every tick.
- **`sync_engine/throttle_monitor.py`**
  - `_derive_small_pool_target(admission_gate, bandwidth_gate,
    disk_io_gate)` is rewritten per guide 7B.2: `admission_gate.
    current_limit` is now the sole positive source. `bandwidth_gate` and
    `disk_io_gate` are consulted only as vetoes — each pulls the target
    down to its own `current_limit` if and only if
    `veto_gate.in_decrease_state()` is `True` this tick. A veto gate that
    is not currently decreasing contributes nothing; its `current_limit`
    is not read at all in that case.
  - Defensive None-handling preserved in the same spirit as 7A:
    `admission_gate=None` falls back to the last derived Gate 4 value
    (mirrors 7A's and the pre-7A empty-list fallback — there is no
    positive source left to read without admission); a missing
    `bandwidth_gate`/`disk_io_gate` is simply skipped as a veto input,
    not treated as a hard failure.
  - Call-site in `_run_tick()` is unchanged — same signature, same three
    arguments; the role split happens entirely inside the function.
    Comment updated to note the 7B behavior.

### CAUTION — what this does NOT change

Per the guide's own scoping: this does not modify `bdp_lanes()`, the
`evaluate()` condition itself (only exposes its outcome), the fleet
lease, the 5C-i proportional cap, or `LARGE_PAYLOAD_SEMAPHORE`'s
derivation (still `bdp_lanes()`-driven, byte-for-byte unchanged). Every
gate's existing multiplicative-decrease behavior is unchanged — a
genuinely saturated network or disk still caps the small pool
immediately, since `in_decrease_state()` fires on the exact same real
signals that already trigger a decrease today.

## Tests

`tests/test_throttle_monitor_section7b.py` — 11/11 passing:

1. `Gate.in_decrease_state()` is `False` on a fresh gate, `True`
   immediately after a decrease-branch `evaluate()`, `False` again after
   a subsequent clean-branch `evaluate()`.
2. Clean run: a veto gate's `current_limit` is not consulted at all when
   it is not in a decrease state, even if lower than admission's.
3. A genuinely decreasing veto gate still pulls the target down to its
   own `current_limit`.
4. Both veto gates decreasing: the lower of the two applies.
5. The exact 7B.1 failure mode — a quiet, healthy gate with a low
   `current_limit` does not silently cap admission's own number.
6. Missing veto gate(s) are skipped; missing admission gate falls back
   to the last derived Gate 4 value.
7. Corner case where 7B's result agrees with 7A's plain `min()` — all
   three gates vetoing.
8. End-to-end regression via the real `_run_tick()`: a bandwidth gate
   fed clean-but-modest samples for 20 ticks never vetoes, and `gate4`
   is shown to never exceed admission's own converged `current_limit`.

`tests/test_throttle_monitor_section7a.py` — 6/6 passing, **3 tests
updated in place** (`test_derive_small_pool_target_reads_min_of_
current_limit`, `test_derive_small_pool_target_ignores_missing_gate`,
`test_low_bandwidth_no_longer_floors_small_pool`): these tests encoded
7A's plain `min(current_limit)`-across-all-three contract, which 7B
intentionally supersedes (guide 7B.2). Each is updated to construct the
non-admission gate(s) in a decrease state where the old contract
implicitly assumed a veto, so they continue to assert their original
intent (missing-gate handling; the raw `bdp_lanes()` reading is never
consulted) under the current, correct contract. The other 3 tests in
that file (all-gates-missing fallback, large-payload-pool untouched,
end-to-end climb past 1) are unaffected by 7B and unchanged.

No regressions: the full existing suite (`test_gate_section2.py` 9/9,
`test_units_section5b_ii.py` 16/16, `test_gate_section6a.py` 5/5,
`test_throttle_monitor_section6b.py` 5/5, `test_pool_split_section5c_i.py`
18/18, `test_calibration_section5a.py` 12/12,
`test_calibration_section5c_ii.py` 10/10, `test_fleet_section3.py` 15/15,
`test_throttle_monitor_section4b.py` 8/8) still passes unchanged.
(`test_apply_ops_section6c.py`'s real-wall-clock daemon-thread test is
unrelated to any file this release touches — not re-run here, same
exclusion 7A's own CHANGES noted.)

## Real-hardware re-verification (non-negotiable, per guide §3) — NOT run yet

This release is not complete on in-process test suites alone. Before 7C
(or before considering Section 7 closed if 7C is skipped):

1. Re-run the 5C-i Closure Checklist's test #1 (small-file baseline) and
   confirm `gate4` climbs past 1 within the AIMD window's normal cadence,
   same bar 7A already met — 7B must not regress it.
2. Grep the fresh log to confirm realized throughput remains inside the
   9,000–11,000 files/hour band.
3. Confirm `LARGE_PAYLOAD_SEMAPHORE`'s behavior is byte-for-byte
   unchanged from the pre-7A/7B run.
4. Re-run the mixed scenario (small burst + concurrent large payload)
   and confirm neither pool starves the other.
5. Specifically for 7B: on real reference hardware, confirm `gate4`
   tracks `admission.current_limit` (not a lower `bandwidth`/`disk_io`
   number) on a clean run, and confirm a real bandwidth/disk_io
   degradation (e.g. throttling the link) still pulls `gate4` down
   immediately via `in_decrease_state()`.

Do not begin 7C until the above pass on real reference hardware.
