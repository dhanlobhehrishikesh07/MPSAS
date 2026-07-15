# MPSAS v25.4A — Integration & Safety Net (partial)

Companion: MPSAS_Section4_Split_Developer_Guide.docx, Section 4A only
(original guide §4.1-4.3). Sections 4B (Testing & Logging) and 4C
(Rollout & Caution Reference) are NOT part of this release — per the
split guide, 4B tests this code and 4C ships it in gated phases; neither
has been done yet. Do not treat this as production-ready.

## What shipped

1. **`sync_engine/throttle_monitor.py` (new, L4).** Owns the per-tick
   evaluate() calls for local Gates 0-2, Gate 4's derivation
   (min(gate0, gate1, gate2, fleet_lease)), and the Section 3 fleet-lease/
   cooldown/heartbeat checks. `start_monitor(project)` / `stop_monitor()`
   are the entry points — **not called anywhere by default**, same
   "land the code, don't flip it on" discipline as v25.1-v25.3.

2. **`sync_engine/state.py`**: added `resize_transfer_semaphore()` (grows
   TRANSFER_SEMAPHORE by releasing permits immediately; shrinks by
   absorbing permits on a background daemon thread so a shrink never
   blocks the monitor's own tick), plus `report_chunk_result()` and
   `record_file_completed()`/`get_recent_completions()`.

   **JUDGMENT CALL — layering:** the guide's prose puts the semaphore
   resize in transfer.py and the per-chunk reporting call inside
   sync_ops.py/apply_ops.py directly. Neither is possible without
   breaking the project's own upward-only layering rule
   (sync_engine_developer_guide.docx): transfer.py never owned
   TRANSFER_SEMAPHORE (state.py always has), and sync_ops.py/apply_ops.py
   are L3 while throttle_monitor.py is L4 — an L3 module cannot import
   an L4 module. All three functions were implemented in state.py (L1,
   which already owns LOCAL_GATES/TRANSFER_SEMAPHORE) instead, and
   throttle_monitor.py re-exports them so the guide's call pattern still
   reads correctly. Full reasoning in throttle_monitor.py's module
   docstring.

3. **`sync_engine/sync_ops.py`**: upload chunk worker now times each
   chunk and reports success/failure + latency into the `bandwidth` gate;
   a successful atomic upload reports into the throughput-floor tracker.

4. **`sync_engine/apply_ops.py`**: download chunk worker reports into the
   `disk_io` gate (JUDGMENT CALL: guide doesn't specify which of Gate
   0/1/2 each file should report into — uploads are network-bound
   ("bandwidth"), downloads add a local disk write ("disk_io")); a
   verified-successful download reports into the throughput-floor
   tracker.

5. **4A.3 throughput floor**: `check_throughput_floor()` ported verbatim
   from the guide. Added `check_mbps_floor()` as its huge-payload
   counterpart per the guide's own CAUTION box ("track two separate
   baselines, not one blended number") — `BASELINE_MBPS_LARGE` is left
   as `None`/TODO(4B) since the guide gives no number; 4B's huge-payload
   test is what should produce it. `ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT`
   is `False` — the breach is detected and logged every tick regardless,
   but no corrective action is wired yet; that's explicitly a 4C rollout
   step (guide 4C.1, step 6).

6. **`sync_engine/__init__.py`**: additive exports only, same pattern as
   every prior section.

## What did NOT ship (belongs to 4B/4C, not this release)

- The 8-test protocol (4B.1) has not been run — none of this has been
  exercised against real hardware or a real fleet yet.
- The debug-logging standard (4B.2) — current logging uses existing
  `log.debug`/`log.warning` calls inline, not yet audited against 4B's
  full spec (e.g. "every gate evaluate() call at DEBUG" is already true
  via gate.py from Section 2, but a dedicated calibration-at-startup INFO
  summary tied to this section hasn't been added).
- Nothing in `threads.py`/`initiator.py` calls `start_monitor()` — the
  monitor thread does not run in the shipped app yet. That wiring is a
  4C rollout step, gated on 4B's test results.
- Throughput-floor *enforcement* (any actual throttling action on
  breach) — detection/logging only, per guide 4C.1 step 6.

## Rollback

Deleting `sync_engine/throttle_monitor.py`, reverting the additive
changes to `sync_engine/state.py`, `sync_engine/sync_ops.py`,
`sync_engine/apply_ops.py`, and `sync_engine/__init__.py`, and reverting
`VERSION` returns the project to v25.3 behavior. Nothing in the shipped
app calls `start_monitor()` by default, so even without rollback the new
code has no effect on a running system until something explicitly starts
the monitor thread.
