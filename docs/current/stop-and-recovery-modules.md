> **Status:** Current · **Last checked:** 2026-12-28 @ 2710e74

# Stop and recovery modules

These eight modules in `sync_engine/` were missing from the older diagrams. This page was written by reading their code. See also the [flowcharts](flowcharts.md).

```mermaid
flowchart LR
  subgraph Stop
    lifecycle --> transfer_control
    lifecycle --> pending
    stop_status
  end
  subgraph Start
    run_state --> catch_up
    pending --> pending_resume
  end
  engine_settings --> lifecycle
  engine_settings --> catch_up
```

The arrows show which part informs which during stop and start. They are not a map of imports.

| Module | What it does | Main functions |
|---|---|---|
| `engine_settings` | Settings for this computer | `load`, `save`, `resolve_drain`, `resolve_catch_up` |
| `lifecycle` | Closes, drains and reopens the five worker pools | `close_top_level_pools`, `drain_top_level`, `hard_stage`, `close_all_pools`, `reopen_pools` |
| `transfer_control` | Abort signal and last progress time | `note_progress`, `seconds_since_progress`, `reset` |
| `stop_status` | Shows how a stop is going | `begin`, `update`, `finish`, `snapshot` |
| `pending` | List of accepted work that is not finished | `load_pending`, `save_pending`, `pending_count` |
| `pending_resume` | Checks saved work and sends it again | `resume_pending` |
| `run_state` | Records whether the last run stopped cleanly | `begin_run`, `end_run` |
| `catch_up` | Finds files that were never sent | `run_catch_up`, `run_recovery_reconciliation` |

## Settings

Stored in `engine_settings.json`. If the file is missing or invalid, the defaults are used.

| Key | Default | Meaning |
|---|---|---|
| `drain_mode` | `seconds` | `seconds` or `until_done` |
| `drain_deadline_s` | 30 | Time for running files to finish |
| `stall_guard_s` | 120 | End the wait if no progress for this long; 0 turns it off |
| `catch_up_scan` | `since_last_run` | `since_last_run`, `all` or `off` |

## Local files

These are made on each computer and are not synced.

| File | Holds |
|---|---|
| `engine_settings.json` | The settings above |
| `engine_run_state.json` | Run marker and scan time |
| `pending_work.json` | Unfinished uploads and downloads |
| `stop_status.json` | Progress of the current stop |
| `force_stop.flag` | Request to force the stop |

## Rules to keep

- Chunk pools stay open while any file is still running.
- The hard stage does not interrupt a network call that has already started.
- After an unclean stop, files are not sent again until the remote inventory has been read.
- A staging file (`.mpsas-part`) that is in use is never removed.
