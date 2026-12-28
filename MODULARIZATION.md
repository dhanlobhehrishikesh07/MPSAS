> **Status:** Current · **Last checked:** 2026-12-28 @ 46fd290

# Module design

The engine lives in `sync_engine/`. `__init__.py` is the package entry point, and `core.py` at the project root keeps older `import core` callers working.

Written from the code; the app was not run. See also the [architecture overview](docs/current/architecture.md) and the [flowcharts](docs/current/flowcharts.md). The record of the original split of `core.py` is kept in [history](docs/history/reference/modularization-record.md).

## Design rules

1. Sending (`sync_ops.py`) and receiving (`apply_ops.py`) do not import each other, so an applied change is not sent out again by that path.
2. Locks and pools needed by several modules belong in `state.py`.
3. A new module gets a row below in the same commit. The documentation check warns if it is missing.

## Foundation and helpers

| Module | Job | Imports from the engine |
|---|---|---|
| `config.py` | Constants: paths, Firebase and Drive settings, chunk size, timeouts | none |
| `utils.py` | Timestamps, file hashing, CPU and RAM headroom | none |
| `indexed_store.py` | Dictionary with a built-in reverse lookup | none |
| `engine_settings.py` | Local per-machine settings | none |
| `gate.py` | Admission gate rules and AIMD mathematics | none |
| `thread_registry.py` | Bookkeeping of worker handles | none |
| `worker_pool.py` | Resizable worker pool | thread_registry |
| `transfer_control.py` | Shared signals for a safe stop | none |

## Shared state and outside services

| Module | Job | Imports from the engine |
|---|---|---|
| `state.py` | Locks, pools and dictionaries shared by modules | calibration, config, gate, throttle_monitor, utils, worker_pool |
| `firebase_client.py` | Firebase Realtime Database access and device name | config |
| `drive_client.py` | Google Drive login, chunk upload, download and delete | config |
| `calibration.py` | Measures this device at start and builds its gates | config, drive_client, fleet_client, gate, utils |
| `fleet_client.py` | Coordinates several servers: quota, cooldown, heartbeat | firebase_client |

## Records

| Module | Job | Imports from the engine |
|---|---|---|
| `inventory.py` | File and folder listing of each project | config, firebase_client, indexed_store, utils |
| `journal.py` | Log of actions and each device's checkpoint | config, firebase_client, state, utils |
| `transfer.py` | Chunk progress and receiver confirmations | firebase_client, state, utils |
| `pending.py` | Accepted but unfinished work, saved across stops | none |

## Sending and receiving

| Module | Job | Imports from the engine |
|---|---|---|
| `watcher.py` | Watches local folders for changes | config, inventory, readiness, state, sync_ops |
| `readiness.py` | Waits until a new file is safe to read | config |
| `sync_ops.py` | Sender side: hash, upload, publish | config, drive_client, firebase_client, inventory, journal, pending, state, transfer, transfer_control, utils |
| `apply_ops.py` | Receiver side: apply a change to local disk | config, drive_client, firebase_client, inventory, pending, state, throttle_monitor, transfer, transfer_control, utils, worker_pool |
| `replay.py` | Applies journal entries missed while offline | apply_ops, firebase_client, journal, state |

## Coordination and upkeep

| Module | Job | Imports from the engine |
|---|---|---|
| `infra_stream.py` | Server and project registration and live status | config, firebase_client, journal, state, utils |
| `stream_bridge.py` | Live Journal and Transfer listeners per project | config, firebase_client, journal, replay, state, transfer |
| `reconciliation.py` | Repairs differences that events missed | apply_ops, firebase_client, inventory, journal, utils |
| `janitor.py` | Periodic cleanup of finished or stale transfers | config, drive_client, firebase_client, journal, reconciliation, state, transfer, utils |
| `throttle_monitor.py` | Periodic adjustment of the gates | apply_ops, calibration, config, fleet_client, gate, state |

## Start, stop and recovery

| Module | Job | Imports from the engine |
|---|---|---|
| `lifecycle.py` | Ordered close, drain and reopen of worker pools | apply_ops, state, sync_ops, transfer_control |
| `run_state.py` | Records whether the last run stopped cleanly | none |
| `catch_up.py` | Finds files the watcher could not have seen | config, firebase_client, inventory, reconciliation, state, watcher |
| `pending_resume.py` | Resumes saved pending work | apply_ops, firebase_client, inventory, journal, pending, readiness, state, sync_ops, utils |
| `stop_status.py` | Progress of a stop, read by GUI, ICL and SCL | transfer_control |
