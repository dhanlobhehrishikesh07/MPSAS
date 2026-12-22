# One Click Server  –  Phase 1 (Realtime Firebase Edition)

> **MultiGate Adaptive Throttling Engine:** `sync_engine/` now ships
> MultiGate, the five-gate (admission / bandwidth / disk_io / api_quota /
> concurrency) throttling system that replaced the old static
> `DYNAMIC_MAX_LANES` constant. Current status is v25.8F — **Phase 1
> ("close the concurrency-dispatch gap") is complete**, Sections 1A–1I
> all landed (1I, new in v25.8F, corrects an incomplete claim made in
> v25.8C/v25.8E — see `CHANGES_v25.8F.md` for the full account); see
> `MULTIGATE_STATUS_AND_ROADMAP.md` for what's live vs.
> still open (Phases 2–6 remain), and `CHANGES_v25.8F.md` (and the
> `CHANGES_v25.*.md` files before it) for the release-by-release
> history. `MODULARIZATION.md` documents the module layering
> (`sync_engine/`'s L0–L4 layers) the throttling engine and the rest of
> the sync path both follow.

## What was fixed

| # | Bug | Fix |
|---|-----|-----|
| 1 | `get_status_snapshot()` raised `KeyError: 'server_dir'` → dashboard crash | Added `server_dir` to the snapshot dict |
| 2 | Firebase stream callbacks invoked Tkinter directly from background thread → random UI crashes | All GUI updates now go through `core.set_gui_callback()` + `root.after(0, ...)` |
| 3 | `mark_online` / `mark_offline` wrote to local CSV files that no other code read | Replaced with pure Firebase writes; stream updates LIVE_STATE for every running instance |
| 4 | `threads.thread_manager.start()` passed `gui_refresh_callback` that was ignored by stream | Callback is now registered once with `core.set_gui_root` / `core.set_gui_callback` in `App.__init__` |
| 5 | `_handle_infra_event` had an `elif firebase_path == "Projects"` branch but `Projects` was never subscribed | `start_infrastructure_stream` now subscribes to all three paths: `Registered_Server_Locations`, `Online_Servers_Activated`, `Projects` |
| 6 | `LIVE_STATE["offline"]` was only updated when the Online node fired; could be stale | `_recalc_offline()` is called whenever either Registered or Online changes |
| 7 | All server-status state was stored in CSV files that only one instance could write correctly | **All CSV dependency removed** from server presence. Status is 100% Firebase Realtime |

## Testing on the same PC (two windows)

Because `get_device_name()` returns `{hostname}_{folder_name}`, you can run two
independent instances by placing the project in two different folders:

```
C:\servers\instance_A\   →  identity  MYPC_instance_A
C:\servers\instance_B\   →  identity  MYPC_instance_B
```

Both instances share the same Firebase database, so starting/stopping either
one updates the dashboard in the other within ~1 second.

## Running

```
python main.py
```
or double-click `run.bat` on Windows.

## Folder layout

```
<app_dir>/
├── main.py
├── core.py           ← business logic (pure Firebase for server state)
├── gui.py            ← Tkinter GUI
├── threads.py        ← background thread manager
├── debug_logger.py   ← rotating logger + GUI queue
├── setup.py          ← first-run dependency installer
├── serviceAccountKey.json   ← your Firebase service account key
└── Server/
    ├── Offline_To_Change/   ← CSV change queue (offline sync only)
    └── <ProjectName>/       ← per-project local folders
```

## 🚀 Our journey

See how MPSAS grew over 72 versions: **[JOURNEY.md](JOURNEY.md)**
