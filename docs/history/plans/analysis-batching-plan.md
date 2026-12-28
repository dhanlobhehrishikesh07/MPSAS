> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

# MPSAS Codebase — Function Analysis Batching Plan

**Source:** `MPSAS_RESTRUCTURED_v25_8F_1J/MPSAS_RESTRUCTURED/CODE/final_project`
**Scope:** 78 Python files · 22,604 lines · 785 functions/methods (33 classes)
**Reference sheet:** `MPSAS_functions_list.xlsx` (full list of every function, its file, qualified name, type, and line number)

## Why batching

A single analysis pass can reliably cover ~20–40 functions in real depth (step-by-step logic,
edge cases, bugs/risks, how it connects to other functions). Beyond that, quality drops —
output turns into name-guessing instead of actually tracing code. 785 functions is split into
**29 batches** of ~15–35 functions each, grouped so each batch stays inside one logical area of
the codebase (so the person/session doing it has full context, not orphaned fragments).

## Batching rules used

1. Target 20–35 functions per batch, hard cap ~35.
2. Never split a file across batches — **except `gui.py`** (81 functions, the single largest
   file), which is split into 3 sequential parts by line range since no file boundary exists to
   split on otherwise.
3. Files grouped into **tracks** by role, so related logic is reviewed together and batches can
   be assigned/prioritized as units.
4. Tracks ordered by priority: core business logic first, tests last (tests exercise logic
   that's already covered by the earlier tracks, so they benefit from being reviewed after).

## Deliverable per function (what "done" means)

For every function in a batch, 2–3 lines covering:
- **Logic:** what it does, step by step, in brief
- **Edge cases / bugs / risks:** anything that looks fragile, unhandled, or wrong
- **Connections:** what calls it / what it calls, and what that implies

Log results back into a shared sheet (one row per function, same columns as
`MPSAS_functions_list.xlsx` plus a `Notes` column) so results merge into one master file rather
than living in scattered docs.

## Tracks & Batches

### Track A — `sync_engine/` core business logic (highest priority — this is the app's core)

| Batch | Files | # Functions |
|---|---|---|
| A1 | apply_ops.py, calibration.py, config.py | 34 |
| A2 | drive_client.py, firebase_client.py, fleet_client.py | 35 |
| A3 | gate.py, indexed_store.py, infra_stream.py | 33 |
| A4 | inventory.py, janitor.py | 27 |
| A5 | journal.py, readiness.py, reconciliation.py, replay.py | 19 |
| A6 | state.py | 29 |
| A7 | stream_bridge.py, sync_ops.py, thread_registry.py | 30 |
| A8 | throttle_monitor.py, transfer.py, utils.py, watcher.py | 34 |
| A9 | worker_pool.py | 13 |

**Track A total: 254 functions, 9 batches**

### Track B — Handlers (start/stop/restart server instances — small, self-contained)

| Batch | Files | # Functions |
|---|---|---|
| B1 | icl_handlers/restart_server_instance.py, icl_handlers/shutdown_server_instance.py, icl_handlers/start_server_instance.py, scl_handlers/_icl_bridge.py, scl_handlers/_pid_lock.py, scl_handlers/force_restart_server.py, scl_handlers/force_shutdown.py, scl_handlers/force_startup.py, scl_handlers/shutdown_layer1.py, scl_handlers/shutdown_server.py, scl_handlers/start_server.py, scl_handlers/start_server_room.py | 15 |

**Track B total: 15 functions, 1 batch**

### Track C — Top-level orchestration / entry points

| Batch | Files | # Functions |
|---|---|---|
| C1 | cc_bridge.py, command_center.py, core.py, debug_logger.py, icl_loader.py | 23 |
| C2 | initiator.py, rect.py, setup.py, system_actions.py, threads.py | 34 |
| C3 | vtest_race_suite.py, main.py *(main.py has 0 top-level `def`s — review its script-level flow directly, not per-function)* | 10 |

**Track C total: 67 functions, 3 batches**

### Track D — `gui.py` (81 functions — largest single file, split by line range)

| Batch | Lines | # Functions |
|---|---|---|
| D1 | 73–639 | 27 |
| D2 | 674–1225 | 27 |
| D3 | 1233–1948 | 27 |

**Track D total: 81 functions, 3 batches**

### Track E — `tests/` (lowest priority — run after the logic they test is documented)

| Batch | Files | # Functions |
|---|---|---|
| E1 | test_apply_ops_section1f.py | 22 |
| E2 | test_apply_ops_section1i.py, test_apply_ops_section6c.py | 33 |
| E3 | test_calibration_section5a.py, test_calibration_section5c_ii.py, test_concurrency_fix.py | 26 |
| E4 | test_fleet_section3.py | 25 |
| E5 | test_gate_section2.py, test_gate_section6a.py, test_phase1_download_baseline.py | 33 |
| E6 | test_phase1_resize_under_load.py | 24 |
| E7 | test_pool_split_section5c_i.py, test_state_sync_dispatch_pool.py | 32 |
| E8 | test_sync_ops_section1e.py, test_sync_ops_section1j.py | 28 |
| E9 | test_thread_registry.py, test_throttle_monitor_section1g.py | 32 |
| E10 | test_throttle_monitor_section1j3.py, test_throttle_monitor_section4b.py | 31 |
| E11 | test_throttle_monitor_section6b.py, test_throttle_monitor_section7a.py, test_throttle_monitor_section7b.py | 33 |
| E12 | test_throttle_monitor_section7c.py, test_units_section5b_ii.py | 31 |
| E13 | test_worker_pool.py *(also covers test_surgery.py, which has 0 top-level `def`s — review its script-level flow directly)* | 18 |

**Track E total: 368 functions, 13 batches**

## Totals check

254 (A) + 15 (B) + 67 (C) + 81 (D) + 368 (E) = **785** ✅ matches full function count.

## Progress

**Status: 4 / 29 batches done (A1–A4 — 129/785 functions).** Live tracking, ownership, and dates
per batch live in `MPSAS_AUDIT_CHECKLIST.md`; per-function analysis lives in the `Functions`
sheet of `MPSAS_functions_list.xlsx` (each analyzed row has `Status = Done`).

## Suggested order

1. **Track A** (core logic) — do this first, it's what everything else depends on.
2. **Track B** (handlers) — small, quick, self-contained.
3. **Track C** (orchestration) — needs Track A context to make sense of what it's wiring together.
4. **Track D** (`gui.py`) — UI layer, can run in parallel with A–C once someone's free.
5. **Track E** (tests) — last; reviewing tests is faster once the logic they exercise is already
   understood from Tracks A–D, and any mismatch between test and logic becomes obvious.

Batches within a track can be split across people/sessions freely — they don't depend on each
other. Cross-track dependencies (e.g., Track C calling into Track A) are worth noting in the
`Notes` column when found, so the master sheet ends up documenting the call graph too.
