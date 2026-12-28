> **Status:** Current · **Last checked:** 2026-12-28 @ 2fe88d6

# MPSAS architecture

MPSAS keeps project folders the same on several computers. This page was written by reading the code. The app was not run to confirm it.

## Overview

```mermaid
flowchart LR
  subgraph A["Computer A (sender)"]
    W[watcher] --> R[readiness] --> S[sync_ops]
  end
  subgraph C["Cloud"]
    D[("Google Drive<br/>file chunks")]
    F[("Firebase<br/>inventory, journal, transfer")]
  end
  subgraph B["Computer B (receiver)"]
    SB[stream_bridge] --> AP[apply_ops]
  end
  S -->|1 upload chunks| D
  S -->|2 publish records| F
  F -->|3 notify| SB
  D -->|4 download chunks| AP
  AP -->|5 report done| F
```

## Main parts

| Part | Files | Job |
|---|---|---|
| Window and engine | `main.py`, `gui.py`, `threads.py` | Start and stop the engine |
| Sender | `watcher`, `readiness`, `sync_ops` | Notice and send changes |
| Receiver | `stream_bridge`, `apply_ops`, `replay` | Apply changes from others |
| Records | `inventory`, `journal`, `transfer` | What exists, what happened, what is moving |
| Cloud access | `firebase_client`, `drive_client` | Talk to Firebase and Drive |
| Speed control | `calibration`, `gate`, `throttle_monitor`, `worker_pool`, `fleet_client` | Decide how much runs at once |
| Stop and recovery | `lifecycle`, `pending`, `pending_resume`, `run_state`, `stop_status`, `catch_up` | Stop safely and continue later |
| Cleanup and repair | `janitor`, `reconciliation` | Remove used chunks and fix missing files |
| Remote control | `initiator.py`, `scl_handlers/`, `icl_loader.py`, `icl_handlers/` | Start and stop from another computer |

Module names without a folder are in `sync_engine/`.

## How one new file travels

1. `watcher` sees the file and skips it if it is already tracked or uploading.
2. `readiness` checks the file before it is sent.
3. `sync_ops` uploads it to Drive in chunks.
4. After the chunks, it publishes the inventory, journal and transfer records in one Firebase update.
5. On another computer, `stream_bridge` receives the records.
6. `apply_ops` downloads into a staging file, checks each chunk and the whole file, then saves it.
7. The receiver marks its copy as done.
8. When all receivers are done, the sender's `janitor` removes the chunks from Drive.

If no other computer is registered, the file is only recorded locally.

## Start and stop

**Start:** note the run state, reopen worker pools, load saved work, start the speed monitor, open Firebase listeners and folder watchers, start cleanup and project discovery, then resume saved work.

**Stop:** close intake, refuse new files, let running files finish, force the rest after a limit, save unfinished work, stop the monitor, save checkpoints, mark the run as clean.

At start, each project replays missed journal entries and scans for files that were never sent. After an unclean stop, it also runs a recovery check.
