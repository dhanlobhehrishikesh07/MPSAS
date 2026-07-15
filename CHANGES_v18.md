# MPSAS v18 — Single-Bootstrap Auto-Launch + GUI Throughput/Lag Fixes

## Guarantee (unchanged from v17, still holds)
`sync_engine/` was not touched at all in this pass. Nothing new imports
sync_engine directly except core.py's existing facade. The scl layer
(initiator.py + scl_handlers/) remains a separate OS process from the
core sync engine; the icl layer remains restricted to
thread_manager.start()/.stop()/.is_running() only.

## 1. initiator.py — single manual bootstrap step

Problem: after starting initiator.py, getting main.py running with a
correctly tracked PID required either (a) sending an scl command through
Firebase/console, or (b) running main.py manually — which silently skips
PID registration (current_run.pid is only ever written by scl_handlers/),
leaving initiator.py blind to that instance and able to double-launch it
later.

Fix: initiator.py now optionally auto-launches main.py on its OWN first
boot, by calling the *same* scl_handlers.start_server_room.execute() (or
start_server.execute() for eager engine start) that a remote command
would call — not new launch logic. This means a bootstrap launch and a
remote-triggered launch register current_run.pid identically.

Config (top of initiator.py):
- AUTO_LAUNCH_MAIN_ON_BOOT = True/False
- AUTO_LAUNCH_MODE = "room" (GUI+PID registered, engine idle until told)
               or "instantiate" (GUI + engine both start immediately)

Default is "room" — deliberately not eager, so the choice of when the
core engine actually starts stays with whoever's watching (local button
or a remote icl/scl command), even on a fresh boot.

## 2. scl_handlers/start_server.py — missing pid-lock parity

start_server_room.py already used _pid_lock to close the race between
"check if already running" and "write current_run.pid". start_server.py
(the --auto-start variant) was missing this — two near-simultaneous
start_server commands could both pass the not-running check and both
launch a process. Now uses the same _pid_lock.acquire()/release().

## 3. gui.py — window state

App now opens with self.state("zoomed") instead of a fixed
1200x820 geometry. This is Windows' maximize state, not borderless
fullscreen — title bar, minimize, restore-down, and close all remain
present and functional. Falls back silently if the platform doesn't
support "zoomed".

## 4. gui.py — layer-3-dependent tabs are now honestly gated

Servers / Projects / Sync tabs read from core.LIVE_STATE /
core.PROJECT_SYNC_STATE, which only populate once
thread_manager.start() has actually run (start_infrastructure_stream /
subscribe_project_streams). Previously these tabs were always clickable
and would silently show empty/stale data if the core engine wasn't
running on this instance.

Now: a poll (piggybacked on the existing 2s _poll_status loop, not a new
timer) checks tm.thread_manager.is_running() and disables/enables these
three tabs accordingly. Polling (not just checking inside _start()/
_stop()) matters because the engine's running state can also change via
a remote icl command dispatched on its own thread — the local button
isn't the only source of truth.

Dashboard, Command Centre, and Debug Log are never gated:
- Dashboard shows Firebase connectivity / key-file / dir info that's
  valid independent of the core engine.
- Command Centre must stay usable specifically because it's the surface
  that can start the core engine remotely in the first place — gating it
  on the core engine's state would be circular.
- Debug Log is driven by its own queue (_poll_log), independent of any
  of this.

## 5. gui.py — the actual GUI-lag fix

Root cause: _on_firebase_update() (fired via root.after() from the core
engine's throttled 0.5s-min GUI-update trigger) was unconditionally
rebuilding ALL FOUR data tabs on every tick — full clear + full reinsert
of each ttk.Treeview, regardless of which tab the user was actually
looking at. _refresh_transfer_list() in particular scales with in-flight
transfer count, i.e. it got MORE expensive the faster the core engine
was syncing — directly working against the 11,000 files/hour throughput
goal by making the busiest moments the laggiest ones.

Fix: _on_firebase_update() now only rebuilds the tree for whichever tab
is currently selected (_refresh_visible_tab()). _dash_refresh() stays
unconditional since it's just label.config() calls (including the
persistent top status bar), not a tree rebuild. Switching tabs
(_on_tab_changed) now also triggers an immediate refresh of the
newly-selected tab, so you don't wait up to 0.5s for stale-to-fresh on
tab switch.

Command Centre was already immune to this problem — it uses its own
dedicated Firebase listeners (telemetry + per-device command status),
attached only while the tab is visible (_cc_attach_listeners /
_cc_detach_listeners), and was never routed through
_on_firebase_update()/_refresh_transfer_list() at all. No changes needed
there; noting it here because it's the existing pattern the tab-gating
and visible-tab-only refresh above now follow.

## Not touched
sync_engine/*, core.py, threads.py, debug_logger.py, system_actions.py,
command_center.py, icl_loader.py, icl_handlers/*,
scl_handlers/force_restart_server.py, scl_handlers/shutdown_server.py,
scl_handlers/_pid_lock.py.

## Known follow-ups (flagged, not silently decided)
1. No crash-recovery watchdog yet: if main.py dies unexpectedly (crash,
   kill, power blip), nothing currently relaunches it. initiator.py's
   telemetry loop will correctly report core_engine_running: False, but
   won't act on it. Same reused-handler pattern (call
   scl_handlers.start_server_room.execute()) would apply here too if
   wanted.
2. Manual `python main.py` (bypassing initiator.py entirely) still never
   writes current_run.pid, so it remains invisible to initiator.py and
   can still be double-launched by a later scl start command. Auto-launch
   removes the *need* for manual launches on a fresh box, but doesn't
   prevent someone from still doing it.
3. Servers/Projects/Sync tab-gating disables the tabs outright rather
   than showing a "core engine not running" placeholder with last-known
   cached data. Flagged as an open UX decision from the design
   discussion; outright disable was chosen as the simpler first pass.
