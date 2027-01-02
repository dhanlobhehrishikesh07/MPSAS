# Plan

## Focus (deepest work)
The MultiGate adaptive throttling engine, wherever its logic lives. The whole project is audited; no file is excluded in advance.
Aim: raise files per hour and recover by itself, without losing or corrupting files.
Template: v0.2.1.

## Stages
| Step | Work | Done when |
|---|---|---|
| A0 | baseline: commit, environment, tests, secret scan | results saved |
| A1 | inventory; trace everything that reaches the focus; set depth | no file at `TBD` |
| A2 | expected behaviour and acceptance criteria | owner approved them |
| A3 | as built: data flow, threads, shared state, units | every requirement linked to code or marked missing |
| A4 | focus verification (D3) | each focus requirement has a verdict |
| A5 | rest of the project (D1, D2) | coverage complete |
| A6 | system tests: multi-device, long run, recovery, benchmarks | results with evidence level |
| E | expectation audit: owner's wishes against what was shown | each wish has a verdict |
| A7 | gaps and roadmap, in dependency order | owner approved |
| A8 | independent review in a fresh chat | challenges answered |

Find everything first, then fix in separate sessions. The owner may pull forward a fix for data loss,
security, or a bug that blocks testing.

## Depth
- D1: read, purpose, tools, security scan. Every file.
- D2: D1 plus line review, tests, failure cases.
- D3: D2 plus maths, units, concurrency, fault injection, experiments.
Raise depth when tracing shows a file affects the focus. Never lower it.

## Severity
S1 data loss, crash or security hole. S2 wrong result or feature not connected.
S3 fails in an edge case. S4 cleanup or wording.

## Success goals
Record the owner's wishes as requirements of kind `expectation`, each with a way to test it.
Correct and complete results come before speed. Set numbers in A2, per workload.

## Borrowed from (guidance only, no compliance claim)
ISO/IEC/IEEE 12207 (life cycle), ISO/IEC 25010 (quality), ISO/IEC/IEEE 29148 (requirements), IEEE 1028 (reviews).

## Session estimate (D-008, approved 2027-01-01)
Estimates, not limits. Depth rules and D-007 win over the count; anything not fully checked stays `PARTIAL`.

| Stage | Sessions | Content, in order |
|---|---|---|
| A5 rest | 6 | remaining Python; history guides and plans; reference, testing notes and versions; archived text; diagrams; XML, Word, Excel, PDF and images |
| A6 | 6 | setup and speed against best fixed lanes; drops, errors and recovery; probing and limit logs; 1-3 device sharing; must-never rules; real devices, Drive and Firebase |
| E | 1 | verdict for each wish |
| A7 | 1 | gaps and roadmap |
| A8 | 2 | independent review |

Fix sessions and re-checks are not counted.

## A5 close: full read of code files (D-011)
90 of 134 code files are not recorded as fully read: 42 app files and 48 test files.
Read every line, comments, docstrings and log calls included. Tests: also check that each test would fail if the behaviour broke.
Report only what has evidence. A file not finished stays `PARTIAL` for the next session.
A6 starts when no `.py` or `.bat` file is `PARTIAL`.

| Session | Group | Files | Lines |
|---|---|---|---|
| C1 | Recovery and records | `sync_engine/reconciliation.py`, `sync_engine/journal.py`, `sync_engine/transfer.py`, `sync_engine/janitor.py`, `sync_engine/stream_bridge.py`, `sync_engine/indexed_store.py`, `sync_engine/inventory.py` | 1779 |
| C2 | Start, stop and intake | `threads.py`, `sync_engine/watcher.py`, `sync_engine/catch_up.py`, `sync_engine/replay.py`, `sync_engine/pending.py`, `sync_engine/pending_resume.py`, `sync_engine/readiness.py` | 1785 |
| C3 | Send path and services | `sync_engine/sync_ops.py`, `sync_engine/drive_client.py`, `sync_engine/firebase_client.py`, `sync_engine/config.py`, `sync_engine/utils.py`, `sync_engine/transfer_control.py`, `sync_engine/infra_stream.py` | 1997 |
| C4 | State and gates | `sync_engine/state.py`, `sync_engine/gate.py`, `sync_engine/worker_pool.py`, `sync_engine/thread_registry.py` | 2243 |
| C5 | Fleet, lifecycle, logging and stop control | `sync_engine/fleet_client.py`, `sync_engine/lifecycle.py`, `sync_engine/run_state.py`, `sync_engine/stop_status.py`, `sync_engine/engine_settings.py`, `debug_logger.py`, `gui_stop_controller.py`, `icl_handlers/shutdown_server_instance.py`, `scl_handlers/_drain_wait.py`, `scl_handlers/force_shutdown.py`, `scl_handlers/shutdown_server.py` | 1916 |
| C6 | Window and scripts | `gui.py`, `auto_6d4_gui.py`, `main.py`, `run.bat`, `RUN_ALL_6D4.bat`, `tools/check_docs.py` | 2606 |
| C7 | Tests, part 1 | `tests/_crash_child.py`, `tests/conftest.py`, `tests/test_6d5_fixes.py`, `tests/test_apply_ops_section1f.py`, `tests/test_apply_ops_section1i.py`, `tests/test_apply_ops_section6c.py`, `tests/test_apply_ops_staging.py`, `tests/test_calibration_section5a.py` | 2362 |
| C8 | Tests, part 2 | `tests/test_calibration_section5c_ii.py`, `tests/test_catch_up.py`, `tests/test_concurrency_fix.py`, `tests/test_crash_recovery_process.py`, `tests/test_engine_lifecycle.py`, `tests/test_fleet_section3.py`, `tests/test_gate_section2.py`, `tests/test_gate_section6a.py`, `tests/test_gui_stop_controller.py`, `tests/test_gui_stop_smoke.py` | 2529 |
| C9 | Tests, part 3 | `tests/test_icl_drain_progress.py`, `tests/test_pending_desk.py`, `tests/test_pending_stop_resume.py`, `tests/test_phase1_download_baseline.py`, `tests/test_phase1_resize_under_load.py`, `tests/test_pool_resize_real_concurrency.py`, `tests/test_pool_split_section5c_i.py` | 2663 |
| C10 | Tests, part 4 | `tests/test_readiness_gate.py`, `tests/test_replay_after_crash.py`, `tests/test_run_state.py`, `tests/test_scl_drain_wait.py`, `tests/test_shutdown_real_transfers.py`, `tests/test_state_sync_dispatch_pool.py`, `tests/test_stop_closer.py`, `tests/test_surgery.py`, `tests/test_sync_ops_section1e.py`, `tests/test_sync_ops_section1j.py` | 2561 |
| C11 | Tests, part 5 | `tests/test_thread_registry.py`, `tests/test_throttle_monitor_section1g.py`, `tests/test_throttle_monitor_section1j3.py`, `tests/test_throttle_monitor_section4b.py`, `tests/test_throttle_monitor_section6b.py`, `tests/test_throttle_monitor_section7a.py`, `tests/test_throttle_monitor_section7b.py` | 2410 |
| C12 | Tests, part 6 | `tests/test_throttle_monitor_section7c.py`, `tests/test_units_section5b_ii.py`, `tests/test_worker_pool.py`, `tests/test_worker_pool_badges.py`, `tests/test_worker_pool_shrink_under_backlog.py`, `tests/test_worker_pool_shutdown.py` | 1609 |
