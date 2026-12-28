> **Status:** Current · **Last checked:** 2026-12-28 @ 694a47d

# MPSAS flowcharts

Written by reading the code. The app was not run to confirm these flows. See also the [architecture](architecture.md).

## 1. Start

```mermaid
flowchart TD
  A[Start requested] --> B{Already starting or running?}
  B -->|Yes| C[Ignore]
  B -->|No| D[Note run state and reopen pools]
  D --> E[Load saved work and start speed monitor]
  E --> F[Open Firebase listeners and folder watchers]
  F --> G[Start cleanup and project discovery]
  G --> H[Resume saved work, if any]
  H --> I[Running]
```

## 2. Sync one new file

```mermaid
flowchart TD
  A[Watcher sees a file] --> B{Already tracked or uploading?}
  B -->|Yes| C[Skip]
  B -->|No| D[Readiness check]
  D --> E{Other computers registered?}
  E -->|No| F[Record locally only]
  E -->|Yes| G[Upload chunks to Drive]
  G --> H[Publish inventory, journal and transfer records]
  H --> I[Receiver downloads and checks the file]
  I --> J[Receiver marks done]
  J --> K[Sender cleanup removes chunks]
```

## 3. Safe stop

```mermaid
flowchart TD
  A[Stop requested] --> B[Close intake and refuse new files]
  B --> C[Let running files finish]
  C --> D{All finished cleanly?}
  D -->|No: time limit, stall or force stop| E[Fail remaining chunks fast]
  D -->|Yes| F[Close pools]
  E --> F
  F --> G[Save unfinished work]
  G --> H[Stop monitor and save checkpoints]
  H --> I[Mark run as clean]
  I --> J[Stopped]
```

## 4. Recovery at start

Runs for each project.

```mermaid
flowchart TD
  A[Project starts] --> B[Replay missed journal entries]
  B --> C{Last run stopped cleanly?}
  C -->|No| D[Recovery check against the inventory]
  C -->|Yes| E[Scan for files never sent]
  D --> E
  E --> F{Scan finished?}
  F -->|Yes| G[Scan complete]
  F -->|No| H[Marked incomplete]
```

## 5. Remote control

```mermaid
flowchart TD
  CC[Command Centre writes a command to Firebase] --> L{Command level}
  L -->|Process: start or stop the program| I[initiator.py runs scl_handlers]
  L -->|Engine: start or stop syncing| G[icl_loader.py runs icl_handlers]
  I --> R[Result written back to Firebase]
  G --> R
```

A command that is too old is marked failed and not run.

The process command `shutdown_server` ends the program directly, without waiting for running files. `force_shutdown` and `force_restart_server` ask the engine to stop first.
