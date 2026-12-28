> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

# MPSAS Function Analysis — Audit Checklist

**Purpose:** Track which batches (from `MPSAS_ANALYSIS_BATCHING_PLAN.md`) have been analyzed,
so this can be handed from auditor to auditor without losing progress.
**Companion file:** `MPSAS_functions_list.xlsx` — every function's Logic / Edge Cases-Bugs-Risks /
Connections is filled in on the `Functions` sheet for completed batches; `Batch Summary` sheet
gives the same counts as the table below.

**Legend:** ✅ Done · 🔲 Not started · 🟡 In progress

## Track A — `sync_engine/` core logic (highest priority)

| ✓ | Batch | Files | # Functions | Completed by | Date |
|---|---|---|---|---|---|
| ✅ | A1 | apply_ops.py, calibration.py, config.py | 34 | Claude (this session) | 2026‑09‑25 |
| ✅ | A2 | drive_client.py, firebase_client.py, fleet_client.py | 35 | Claude (this session) | 2026‑09‑25 |
| ✅ | A3 | gate.py, indexed_store.py, infra_stream.py | 33 | Claude (this session) | 2026‑09‑25 |
| ✅ | A4 | inventory.py, janitor.py | 27 | Claude (this session) | 2026‑09‑25 |
| 🔲 | A5 | journal.py, readiness.py, reconciliation.py, replay.py | 19 | | |
| 🔲 | A6 | state.py | 29 | | |
| 🔲 | A7 | stream_bridge.py, sync_ops.py, thread_registry.py | 30 | | |
| 🔲 | A8 | throttle_monitor.py, transfer.py, utils.py, watcher.py | 34 | | |
| 🔲 | A9 | worker_pool.py | 13 | | |

## Track B — Handlers

| ✓ | Batch | Files | # Functions | Completed by | Date |
|---|---|---|---|---|---|
| 🔲 | B1 | icl_handlers/*, scl_handlers/* (12 files) | 15 | | |

## Track C — Top-level orchestration

| ✓ | Batch | Files | # Functions | Completed by | Date |
|---|---|---|---|---|---|
| 🔲 | C1 | cc_bridge.py, command_center.py, core.py, debug_logger.py, icl_loader.py | 23 | | |
| 🔲 | C2 | initiator.py, rect.py, setup.py, system_actions.py, threads.py | 34 | | |
| 🔲 | C3 | vtest_race_suite.py, main.py | 10 | | |

## Track D — `gui.py` (split by line range)

| ✓ | Batch | Lines | # Functions | Completed by | Date |
|---|---|---|---|---|---|
| 🔲 | D1 | 73–639 | 27 | | |
| 🔲 | D2 | 674–1225 | 27 | | |
| 🔲 | D3 | 1233–1948 | 27 | | |

## Track E — Tests (lowest priority, do last)

| ✓ | Batch | Files | # Functions | Completed by | Date |
|---|---|---|---|---|---|
| 🔲 | E1 | test_apply_ops_section1f.py | 22 | | |
| 🔲 | E2 | test_apply_ops_section1i.py, test_apply_ops_section6c.py | 33 | | |
| 🔲 | E3 | test_calibration_section5a.py, test_calibration_section5c_ii.py, test_concurrency_fix.py | 26 | | |
| 🔲 | E4 | test_fleet_section3.py | 25 | | |
| 🔲 | E5 | test_gate_section2.py, test_gate_section6a.py, test_phase1_download_baseline.py | 33 | | |
| 🔲 | E6 | test_phase1_resize_under_load.py | 24 | | |
| 🔲 | E7 | test_pool_split_section5c_i.py, test_state_sync_dispatch_pool.py | 32 | | |
| 🔲 | E8 | test_sync_ops_section1e.py, test_sync_ops_section1j.py | 28 | | |
| 🔲 | E9 | test_thread_registry.py, test_throttle_monitor_section1g.py | 32 | | |
| 🔲 | E10 | test_throttle_monitor_section1j3.py, test_throttle_monitor_section4b.py | 31 | | |
| 🔲 | E11 | test_throttle_monitor_section6b.py, test_throttle_monitor_section7a.py, test_throttle_monitor_section7b.py | 33 | | |
| 🔲 | E12 | test_throttle_monitor_section7c.py, test_units_section5b_ii.py | 31 | | |
| 🔲 | E13 | test_worker_pool.py, test_surgery.py | 18 | | |

## Progress

**4 / 29 batches complete — 129 / 785 functions analyzed (16.4%)**

## Batch A4 — Key findings worth flagging to the next auditor

- **`add_to_inventory` / `remove_from_inventory`**: the local write (RAM+disk) and the Firebase
  write are two independent operations with no atomicity between them — a crash mid-way leaves
  local state and Firebase disagreeing until the next reconciliation pass.
- **`_flush_one`**: a persistently-failing disk flush (e.g. disk full) re-queues itself forever
  with no backoff or give-up threshold — could spin the flusher thread indefinitely on a
  permanently-broken disk.
- **`flush_inventory_now`**: accepts a `timeout` parameter that is never actually used in the
  function body — dead parameter, not a real bound on blocking time.
- **`_uuid_to_local_path_from_inv` / `uuid_to_local_path_from_meta`**: a parent-chain cycle or a
  missing parent folder both produce a silently TRUNCATED path rather than a clear failure signal
  — the caller gets a plausible-looking but potentially wrong `Path` with no way to distinguish
  "fully resolved" from "truncated due to a data problem" without reading debug logs.
- **`_collect_recursive_uuids`**: plain unbounded recursion with no cycle/depth guard — notably,
  `_uuid_to_local_path_from_inv()` elsewhere explicitly guards against parent-chain cycles,
  implying the inventory data *can* have cycles, which would make this function recurse forever.
- **`_janitor_process_entry`**: consensus check uses `registered_servers` from `LIVE_STATE` at
  call time — a server that registers *after* a file already finished syncing to the
  then-existing servers is never checked for that file's consensus (may be intentional, worth
  confirming).
- **`_prune_journal`**: by design, one registered device that never publishes a safe checkpoint
  blocks Journal pruning for the *entire* project indefinitely — correct/safe per its own
  docstring, but an operational risk if a device is ever de-registered late or goes permanently
  offline without being removed from the registry.

## Batch A3 — Key findings worth flagging to the next auditor

- **`_percentile`**: returns `0.0` for empty input rather than raising — a caller that doesn't
  guard for empty samples could read a real "no data" case as an artificially low latency.
- **`bdp_lanes`**: returns `0.0` (never raises) on any bad input, which correctly zeroes a gate's
  lane contribution for `min()` purposes — but also means one bad sensor reading silently zeroes
  a gate for that tick with no anomaly signal.
- **`Gate.__init__`**: silently clamps an inverted `floor > safety_ceiling` up to `floor` rather
  than raising — could mask a real calibration bug behind an easy-to-miss warning log.
- **`IndexedDict._index_key`**: swallows *all* exceptions from the caller-supplied `key_fn` with
  a bare `except Exception` — a real bug in a caller's key function (e.g. a typo'd field name)
  silently produces an unindexed record with no warning.
- **`IndexedDict.__setitem__`/`get_or_create`**: correctness depends entirely on a documented-but-
  unenforced convention ("never mutate a fetched record in place; always reassign") — nothing in
  the code stops a future caller from mutating a record in place and silently desyncing the index.
- **`_merge_projects_event`**: a deep-field project update can be silently dropped if it arrives
  before the project's own top-level entry has landed locally (no queue/retry).
- **`register_project`**: the duplicate-project check reads the local `LIVE_STATE` cache, not a
  fresh Firebase read — two devices creating a same-named project near-simultaneously could both
  pass the check and race to overwrite each other's `id`/`created_at`/`creator` fields.
- **`ensure_dirs`**: the only filesystem helper in this batch with *no* error handling at all — an
  `mkdir` failure here propagates straight to the caller instead of being logged and contained.

## Batch A2 — Key findings worth flagging to the next auditor

- **`drive_delete_file`**: unlike upload/download, has *no retry logic at all* — a single
  transient failure just logs and gives up, which can leak calibration/probe blobs on Drive.
- **`_fb_set` / `_fb_update` / `_fb_push` / `_fb_delete`**: all four silently swallow failures —
  none return a success/failure signal, so a caller can't tell a failed write from a successful
  one without checking logs.
- **`compute_resume_delay`**: confirmed dead code — fully implemented and unit-tested, but never
  called from the tick loop, so devices coming off a shared cooldown currently re-test their
  limit with no jitter (the exact thundering-herd risk it exists to prevent).
- **`apply_token_refill`**: returns `0` on transaction failure, which is indistinguishable from
  "refill succeeded, pool is legitimately at 0" from the return value alone.
- **`_reclaim_one_lease`**: two-step zero-then-credit design is race-safe against concurrent
  servers by design, but a crash *between* the two transactions could lose tokens (zeroed, never
  credited back) — narrow window, not discussed in the code.
- **`init_fleet_quota` / `apply_token_refill`**: both still fall back to `DEFAULT_QUOTA_TOKENS_MAX`
  / `DEFAULT_QUOTA_REFILL_RATE`, which the module's own comments flag as placeholder guesses, not
  Drive's real documented quota.

## Batch A1 — Key findings worth flagging to the next auditor

These are the notable risk items surfaced while analyzing A1 (full detail is in the
`Functions` sheet, `Edge Cases / Bugs / Risks` column):

- **`_apply_create_file_body`**: staging-file pre-allocation (`seek(size-1); write(b"\0")`) can
  produce a *sparse* file on some filesystems — disk space isn't actually reserved up front,
  which is the assumption the rest of the download path relies on.
- **`_download_file_chunks`**: the 20-minute download timeout fails silently — no
  caller-visible failure signal beyond a log line. Worth checking whether anything upstream
  should be notified.
- **`_quarantine_and_retry_corrupted_file`**: correctness depends on a calling convention
  (caller must already hold the `_APPLYING_UUIDS` guard) that isn't enforced in code — a future
  refactor could silently break the retry path.
- **`_apply_move` / `_apply_copy` / `_apply_delete`**: all three can let local inventory and the
  actual filesystem drift out of sync on partial failure (missing inventory entry still attempts
  a move; `rmtree(ignore_errors=True)` swallows delete errors).
- **`run_startup_calibration`**: `project` and `largest_expected_file_mb` are effectively dead
  parameters in production — the one real call site never supplies either, so fleet-cooldown
  checking isn't actually enforced yet and the disk-reserve calc always uses a 200MB placeholder.

## Handoff notes

- Next batch up: **A5** (`journal.py`, `readiness.py`, `reconciliation.py`, `replay.py`, 19 functions).
- Keep filling the same three columns (`Logic`, `Edge Cases / Bugs / Risks`, `Connections`) in
  `MPSAS_functions_list.xlsx` per function, and flip `Status` to `Done` per row as you go.
- Update this checklist's ✓ column and the "Completed by / Date" cells when a batch finishes,
  and add any notable findings to a new "Key findings" section for that batch, same shape as A1's above.
