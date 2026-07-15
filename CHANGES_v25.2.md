# MPSAS v25.2 — Dynamic Multi-Gate Throttling, Section 2 (Per-Device Gates & Calibration)

Implements **Section 2 only** of `MPSAS_Dynamic_MultiGate_Developer_Guide.docx`
("Per-Device Gates & Calibration"), on top of v25.1 (Section 1). Sections 3
(Fleet Coordination Layer) and 4 (Integration, Testing & Rollout) are **not**
implemented in this version.

## Scope

Per the guide's Table 0, Section 2 touches L1:

- `sync_engine/gate.py` — finishes the `Gate` contract from Section 1:
  `record_sample()` and `evaluate()` are now real (guide 2.5), plus a
  `_percentile()` helper the guide's pseudocode calls but never defines.
- `sync_engine/calibration.py` — **new file**. The startup calibration pass
  (guide 2.4: CPU/RAM idle-window sample, Drive bandwidth median-of-3, disk
  write/read) and the three safety-ceiling formulas (guide 2.3).
- `sync_engine/state.py` — extends `_adjust_velocity` (guide 2.1) and adds
  `LOCAL_GATES` / `initialize_local_gates()`, exactly as Table 0 scopes it.
- `sync_engine/__init__.py` — additive export of the new names.
- `tests/test_gate_section2.py` — **new**. Unit tests for the AIMD math with
  mocked sensors, per guide Table 17 rollout step 2. 9/9 passing.
- `gui.py`, `VERSION` — version bump only.

## Zero behavior change by default — verified

This release does not change what the shipped app actually does when it
runs, for the same reason as v25.1: nothing calls the new code by default.

- `initialize_local_gates()` (state.py) is **not called automatically
  anywhere**. Per guide 2.4, calibration is meant to run "once per process
  start, before the monitor loop begins" — but the monitor loop
  (`throttle_monitor.py`) doesn't exist until Section 4, and this app has no
  other natural place to trigger a real Drive round-trip at startup without
  Section 4's orchestration. `LOCAL_GATES` stays `{}` until something calls
  it, and `state.py` verified to import in ~0.1s with zero network activity.
- `_adjust_velocity()`'s existing decision logic (the `current_wait_delay`
  math) is byte-for-byte unchanged — the only addition is a report into
  `LOCAL_GATES["admission"]`, which is a no-op while `LOCAL_GATES` is empty
  (`dict.get()` returns `None`, the report branch is skipped).
- `TRANSFER_SEMAPHORE` sizing is untouched — still `DYNAMIC_MAX_LANES`
  (config.py), unchanged since before v25.1.
- Full-tree diff against v25.1: changes confined to `gate.py`, `state.py`,
  `__init__.py` (+ new `calibration.py`, `tests/`), plus the version-string
  bump in `gui.py`/`VERSION`. `config.py` untouched this round.
- `python -m py_compile` clean across every changed/new file.
- `import sync_engine as core` smoke-checked: fast, no network calls,
  `core.LOCAL_GATES == {}`.
- `tests/test_gate_section2.py`: **9/9 passing** — window-not-full holds
  steady, clean window increases by the relative step, a single failure
  does *not* decrease (anti-thrash), two failures *do* decrease and engage
  cooldown, high p95 latency decreases even with zero failures, cooldown
  holds `current_limit` steady, `current_limit` never exceeds
  `safety_ceiling` or drops below `floor`, and a miscalibrated
  `floor > safety_ceiling` is defensively clamped rather than left inverted.

## Non-negotiable success criteria

Same as v25.1 — trivially sustained, since no runtime transfer/watcher code
path changed:

| Metric | Status after this release |
|---|---|
| Small-file burst throughput (9,000–11,000 files/hour) | Unchanged |
| Success rate (no retry/warning) | Unchanged |
| Accuracy (chunk hash verify pass) | Unchanged |
| Huge single-payload throughput | Unchanged |
| Behavior across mixed device specs | Unchanged (calibration exists but is never invoked) |

## Places this release made an explicit, documented judgment call

The guide's Section 2 text has a few real gaps. Rather than silently paper
over them, each is called out in-code (grep for "TODO(Section 4)" or
"flagged for Section 4 review") and summarized here:

1. **`latency_threshold_ms`** — guide 2.5's `evaluate()` reads
   `self.latency_threshold_ms`, but the guide's own 2.2 constructor snippet
   never defines it. Added as an explicit constructor parameter
   (`gate.py`, default 5000ms) rather than a silent inline magic number.
2. **`avg_worker_mb_footprint`** (admission ceiling formula, guide 2.3) —
   the guide names this input but never gives a value.
   `calibration.AVG_WORKER_MB_FOOTPRINT_ESTIMATE = 50` (MB) is a documented
   placeholder, not a measurement. **Section 4 testing should replace this
   with a real measured number.**
3. **Disk ceiling "capped so free disk space isn't exhausted"** (guide 2.3)
   — the guide states the goal, not a formula.
   `calibration.compute_disk_ceiling()` collapses the ceiling to 0 if free
   disk space is below `2x largest_expected_file_mb`, otherwise passes the
   measured write speed through unchanged. Reasonable, but a judgment call.
4. **What "ok"/"latency_ms" mean for the Admission gate** — `record_sample`'s
   interface (guide 2.2) is written generically for all three local gates,
   but Admission's sensor is CPU/RAM, not a request with a natural latency.
   `state.py`'s extended `_adjust_velocity` uses the existing `<0.2`
   headroom threshold for `ok` and the wall-clock cost of the headroom
   sample itself for `latency_ms` — the closest available analog, not
   something the guide specifies.
5. **Floor vs. "worst observed value" vs. median** — guide 2.4 says both
   "take the median... one bad sample shouldn't skew the baseline" (for
   bandwidth specifically) and "floor = worst observed value during
   calibration" (generally). This implementation treats the median-smoothed
   measurement itself as the conservative floor, with nothing optimistic
   layered on top — see `calibration.py`'s comment at the point floors are
   assigned.

None of these change the zero-behavior-change guarantee above — they only
affect what a *future* calibration run would produce once Section 4 starts
actually calling `initialize_local_gates()`.

## Live credentials — still not touched

Same as v25.1: `serviceAccountKey.json`, `client_secrets.json`, and
`token.json` are carried through unchanged. `calibration.py`'s bandwidth
baseline *would* use them (real Drive upload/download calls) once
Section 4 wires calibration into the actual app startup — but does not do
so automatically in this release. It fails gracefully (conservative
fallback + `WARNING` log, not a crash) if Drive is unreachable when it
eventually is called.

## For future developers — Sections 3 & 4 depend on Section 2's choices

In addition to the full caution list already in `CHANGES_v25.1.md` (still
all applicable), Section 2 adds:

1. **`_fleet_cooldown_active()` in `calibration.py` is a stub that always
   returns `False`.** Guide 2.4's "don't calibrate under fleet load"
   caution can't be honored for real until Section 3 exists. Replace the
   stub body when Section 3 lands — don't add a second cooldown-check
   mechanism elsewhere; this is the one call site.
2. **`initialize_local_gates()` is idempotent by default** (`force=False`)
   — repeated calls after the first are a no-op. Section 4's
   `throttle_monitor.py` should call this once at monitor-loop startup; if
   a later section needs to recalibrate mid-session (e.g. after a
   "Bandwidth baseline unavailable" warning is resolved), it must pass
   `force=True` explicitly, not assume a second call re-runs calibration.
3. **`LOCAL_GATES` only has 3 entries** (`admission`, `bandwidth`,
   `disk_io`) — Gate 3 (`api_quota`, authoritative/hard) and Gate 4
   (`concurrency`, derived) are intentionally not `Gate` instances; don't
   try to look them up in `LOCAL_GATES`. Section 3/4 need their own
   handling for those two.
4. **The three items flagged above** (worker-footprint estimate, disk
   ceiling formula, admission "latency" interpretation) are exactly the
   kind of thing guide 4.4's 8-test protocol should validate against real
   hardware before Section 4 ships — treat them as hypotheses, not settled
   answers.
5. **`state.py`'s extended `_adjust_velocity` reports into
   `LOCAL_GATES["admission"]` only** — Gate 1 (bandwidth) and Gate 2
   (disk_io) are calibrated (they have real `floor`/`safety_ceiling`) but
   nothing feeds their windows yet. Per guide 4.2, that's `sync_ops.py`/
   `apply_ops.py`'s job in Section 4 ("report per-chunk success/failure and
   latency back into the relevant gate's window via a small reporting call
   after each chunk") — don't add that wiring to Section 2/3 files.
6. Keep the asymmetry (guide 1.2/4.7): the tests in
   `tests/test_gate_section2.py` lock in "decrease needs 2 signals, increase
   needs a clean window" — if a future change to `evaluate()` breaks one of
   these tests, that's the signal something violated the design, not a test
   to loosen.

## Rollback

Deleting `sync_engine/calibration.py` and `tests/test_gate_section2.py`,
reverting `sync_engine/gate.py`'s `record_sample`/`evaluate` bodies back to
`NotImplementedError` (or just reverting to the v25.1 file), reverting the
`LOCAL_GATES`/`initialize_local_gates`/`_adjust_velocity` additions in
`sync_engine/state.py`, and reverting the `gui.py`/`VERSION` bump returns
the project to v25.1 behavior. As with v25.1, nothing outside these files
changed, and nothing in the shipped app calls any of this new code by
default, so rollback carries no risk to the running system.
