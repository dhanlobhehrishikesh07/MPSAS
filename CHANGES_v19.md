# MPSAS v19 — Command Centre now sourced from Layer 1, 3-layer live table, command delivery de-prioritized

## Guarantee (unchanged from v17/v18, still holds)
sync_engine/ was not touched at all in this pass — only a *read* was
added (initiator.py now reads Online_Servers_Activated, it never writes
it and never imports sync_engine). Nothing new imports thread_manager
directly.

## The two bugs from the screenshots

**"System active: 0/0" even with initiator running.**
Root cause: the Command Centre's device list came from
`Registered_Server_Locations` / `Online_Servers_Activated`, both of
which are written ONLY by `sync_engine/infra_stream.py` — i.e. only
once Layer 3 (the core sync engine) has actually started. A device
running only Layer 1 (initiator.py) was structurally invisible to the
Command Centre, even though initiator.py had been writing its own
telemetry heartbeat the whole time.

**"'Restart instance' was not sent... a higher-priority command
already had that node."**
Root cause: `command_center.send_command()` used a Firebase transaction
that rejected a new command if an existing "pending" command on that
node had equal-or-higher priority (self > direct > select_all). The
first `restart_server_instance` you sent got written, but nothing was
running yet to consume it and flip its status away from "pending"
(icl_loader.py lives inside main.py's process — Layer 2/3). Every later
resend from you (same "self" priority) then permanently lost the race
against its own earlier, never-processed command.

## 1. system_actions.py
Removed `PRIORITY` dict and `sender_type()`. Per your instruction — a
command given to a device should simply be carried out, not silently
rejected by a priority race. `level_of()` / `path_of()` / `is_destructive()`
unchanged.

## 2. command_center.py
- `send_command()` no longer runs a transaction. Every send is now a
  plain `.set()` on the target node: `{"action", "args", "status": "pending"}`.
  The most recently sent command for a device is always the one that
  gets acted on next; nothing can get permanently stuck the way it did
  in the screenshot.
- Added `telemetry_snapshot()` — a single read of the whole
  `/System_Telemetry` tree. This is the new device source of truth for
  the Command Centre (see #4 below). `registered_devices()` /
  `online_devices()` are untouched and still available if anything else
  wants Layer-3-only data.

## 3. initiator.py
- Telemetry heartbeat now reports all three layers explicitly, every
  tick:
  - `layer1_initiator_active` — always True while this loop is writing
    at all (this process IS Layer 1). The GUI treats a stale heartbeat
    as "not really active" client-side rather than initiator having to
    know it's dead.
  - `layer2_gui_running` — main.py's process is alive (same
    current_run.pid / psutil check that already existed, just given an
    honest name and its own function, `_check_layer2_gui_running()`).
  - `layer3_core_sync_running` — NEW. Reads
    `/Online_Servers_Activated/{device}`, the one node
    `core.start_infrastructure_stream()` (called only from
    `thread_manager.start()`) ever writes. initiator.py can't call
    thread_manager directly (separate OS process), so this is a
    read-only cross-process check via Firebase, in `_check_layer3_core_sync_running()`.
  - `core_engine_running` — kept, same value as `layer2_gui_running`,
    purely for backward compatibility with anything already reading
    that key.
- Heartbeat interval pulled into a named constant,
  `HEARTBEAT_INTERVAL_SECONDS` (default 20s, was a bare `time.sleep(60)`)
  so it's one obvious place to tune responsiveness vs. Firebase write
  volume.

## 4. gui.py — Command Centre tab rebuilt
- **Device list source changed** from `Registered_Server_Locations` /
  `Online_Servers_Activated` to `command_center.telemetry_snapshot()`
  (`/System_Telemetry`). This is the actual fix for "0/0": a device now
  appears the instant its initiator boots, independent of Layer 2/3.
- **Three status dots per row** (L1 / L2 / L3) instead of one system
  dot + an inert placeholder, driven straight off the three telemetry
  booleans above. Green = active, gray = inactive, red = stale (see
  next point). Layer 1's dot gets a brief blink on every heartbeat
  (`_cc_pulse`), same "beat" feel as before.
- **Staleness handling** (`_cc_is_stale` / `_CC_STALE_AFTER_SECONDS =
  90s`, `_cc_poll_freshness()` polling every 5s while the tab is
  visible): a killed/crashed initiator never gets to tell Firebase it
  went offline, so without this, its dots would stay green forever.
  This is a local timer, not a Firebase read, so it has zero sync
  engine impact.
- **Last heartbeat column** shows `last_ping_timestamp` per device,
  turns red when stale.
- **Metrics row** now shows three counts — "Layer 1 · Initiator: x/y",
  "Layer 2 · GUI: x/y", "Layer 3 · Core Sync: x/y" — replacing the old
  single "System active" / dead "Instance active: pending telemetry
  field" labels.
- **Auto-refresh toggle** (`⟳ Auto-refresh: ON/OFF` button, default ON):
  a new root-level listener on `/System_Telemetry`
  (`_cc_on_telemetry_root_event`) rebuilds the row list automatically
  the moment a device is added or removed, WITHOUT rebuilding on every
  routine heartbeat field write from a device already tracked (checked
  via path depth + "already known" membership, not a fresh full read
  each time). Manual "↻ Refresh list" button still there for a forced
  rebuild regardless of the toggle.
- Command send failure dialog wording updated — it no longer blames
  "a higher-priority command", since that mechanism is gone; a failed
  send now means an actual Firebase write error.

## Not touched
sync_engine/*, core.py, threads.py, debug_logger.py, icl_loader.py,
icl_handlers/*, scl_handlers/*.py (still no pid-lock/handler-logic
changes), gui.py's Dashboard/Servers/Projects/Sync/Debug Log tabs.

## Why this can't affect the 11,000 files/hour sync throughput goal
Command Centre has its own dedicated Firebase listeners, attached only
while the tab is visible, exactly like before v19 (see CHANGES_v18 §5).
Nothing added here touches `_on_firebase_update()`,
`_refresh_transfer_list()`, or any sync_engine code path. The one new
periodic timer (`_cc_poll_freshness`, every 5s) only recolors existing
labels/canvas items already in memory — no Firebase read, no tree
rebuild — and only runs while Command Centre is the visible tab.
