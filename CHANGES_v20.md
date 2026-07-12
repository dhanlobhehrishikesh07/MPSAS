# MPSAS v20 — Command Centre button set rebuilt around explicit Layer 1/2/3
control, tri-state heartbeat dots

## Guarantee (unchanged from v17/v18/v19, still holds)
`sync_engine/` was not touched at all in this pass. Nothing new imports
sync_engine or thread_manager directly. All new scl-level orchestration
(force_shutdown, force_startup, the rewritten force_restart_server) talks
to Layer 3 the same way the Command Centre always has for icl actions —
through the `/System_Commands/{device}/gui_control` Firebase node — never
by importing thread_manager cross-process, which isn't possible anyway
(see icl_loader.py's own docstring on why it has to run inside main.py).

## Recap of the layer model (unchanged, just now fully wired to buttons)
- **Layer 1** — `initiator.py`. A separate OS process. Can never be
  started remotely (it's the first remote listener). Can now be told
  to stop remotely (one-way).
- **Layer 2** — `main.py` / the GUI process. Can be started and stopped
  remotely.
- **Layer 3** — the core sync engine (`thread_manager`), a thread living
  *inside* Layer 2's process. Can be started and stopped remotely, but
  only by a Layer 2 process that's already up and running `icl_loader.py`.

## 1. system_actions.py — the 8-action table
Replaced the old 6-entry table (two of which — `start_server_room_instantiate`
and the already-declared `force_shutdown` — had **no matching handler file**
and would have crashed with `ImportError` the moment anyone actually sent
them) with 8 actions that map 1:1 onto the five single-layer toggles plus
three cascades requested:

| Action                     | Level | What it does                                   |
|-----------------------------|-------|-------------------------------------------------|
| `start_server_room`         | scl   | Layer 2 ON (GUI + PID, engine stays idle)        |
| `start_server_instance`     | icl   | Layer 3 ON (idempotent — no-op if already on)    |
| `shutdown_server_instance`  | icl   | Layer 3 OFF (process/GUI untouched)              |
| `shutdown_server`           | scl   | Layer 2 OFF (kills the process, Layer 3 with it) |
| `shutdown_layer1`           | scl   | Layer 1 OFF (initiator self-terminates)          |
| `force_startup`             | scl   | Layer 2 → Layer 3, single forward pass           |
| `force_restart_server`      | scl   | vice-versa cascade (see §4)                      |
| `force_shutdown`            | scl   | Layer 3 → Layer 2 → Layer 1, full cascade        |

No `start_layer1` action exists anywhere in this file, on purpose — see
the model recap above.

`restart_server_instance` (the old toggle-in-place icl handler) is no
longer registered, so it no longer shows up as a Command Centre button.
The file itself (`icl_handlers/restart_server_instance.py`) is untouched
and still perfectly usable — it's superseded by the clean
`start_server_instance` / `shutdown_server_instance` on/off pair plus
`force_restart_server`'s full cascade, not deleted. Re-registering it
later is safe if a plain toggle button is ever wanted again.

## 2. New: icl_handlers/start_server_instance.py
Pure "Layer 3 ON," idempotent — a no-op if the engine's already running,
unlike `restart_server_instance` which always toggles. Same public-surface
rule as every other icl handler: only `thread_manager.start()` /
`.is_running()`, nothing from sync_engine.

## 3. New: scl_handlers/shutdown_layer1.py
Marks this device's telemetry offline, then exits the initiator process
itself via a 2-second-delayed `os._exit(0)` (on its own thread) — the
delay exists purely so `initiator.py`'s `_run_scl_handler` still gets to
write the "success" status back to Firebase before the process disappears;
without it, the command would look permanently stuck at "in_progress."

## 4. New: scl_handlers/_icl_bridge.py
Shared helper the three scl-level cascades use to talk to Layer 3
cross-process: writes the same `{action, args, status:"pending"}` shape
to `gui_control` that `command_center.send_command()` writes, then polls
(not `.listen()` — this runs on a background thread, not an event loop)
for `icl_loader.py` to flip it to a terminal status. Times out gracefully
(returns `status:"timeout"`) if Layer 2 isn't up to consume it — an
expected, normal outcome, not an error, whenever Layer 3 was already off.

## 5. New: scl_handlers/force_shutdown.py
`force_shutdown` action, previously declared but missing its handler
file entirely. Cascade: graceful Layer 3 stop via the icl bridge (lets
the sync engine finish/flush instead of having its threads yanked by a
process kill) → `shutdown_server.execute()` (Layer 2) →
`shutdown_layer1.execute()` (Layer 1, ends with the initiator process
exiting). Nothing on the box restarts on its own after this.

## 6. New: scl_handlers/force_startup.py
`force_startup` action. Just calls the existing `start_server.execute()`
(`main.py --auto-start`), which already brings Layer 2 up and
self-starts Layer 3 ~1s later (see `gui.py`'s existing `--auto-start`
handling) — a single forward pass, no toggling. Layer 1 is untouched;
it's already the thing running this handler.

## 7. Rewritten: scl_handlers/force_restart_server.py
Previously: unconditionally killed whatever was running (abrupt
`process.terminate()`, no graceful Layer 3 stop) and relaunched with
`--auto-start`, regardless of starting state.

Now implements the requested vice-versa cascade:
- **Currently ON** → graceful Layer 3 stop (icl bridge, 10s budget) →
  Layer 2 stop (`shutdown_server.execute()`) → 1s settle → relaunch via
  `start_server.execute()` (Layer 2 + Layer 3 together).
- **Currently OFF** → skip teardown entirely, go straight to the same
  relaunch step.

Either path always ends with both layers up. **Layer 1 (this process)
is never touched or restarted as part of this cascade** — it has to
stay alive to perform the restart. This is a deliberate reading of an
ambiguous point in the spec (some phrasing suggested Layer 1 itself gets
torn down and rebuilt too); doing that would contradict the "Layer 1 can
never be started remotely" rule elsewhere in the same spec — if the
initiator killed itself mid-cascade, nothing could bring Layers 2/3 back
up, let alone Layer 1. Flagged here explicitly rather than silently
decided; if a literal Layer-1-process-restart is actually wanted, that's
a new, separate action (Layer 1 can't restart itself the way a thread
can — it would need a supervisor process wrapping initiator.py, which
doesn't exist yet).

## 8. gui.py — tri-state heartbeat dot colors
Old logic only ever really used two colors per Layer-2/3 dot (green /
grey-border), and only gave Layer 1 the intended red-on-stale behavior.
Replaced with one shared tri-state rule (`_cc_layer_color()`) applied
uniformly to all three per-device dots:

- **Grey** (`GREY_UNKNOWN`, new constant) — this layer's field was never
  reported at all. Truly unknown, not "off."
- **Red** — the device is known/registered (it has telemetry) but this
  layer is not currently trusted as active — either its heartbeat has
  gone stale, or it explicitly reported `false`.
- **Green** — reported `true` and the heartbeat is fresh.

`_cc_pulse()` (the heartbeat blink) now runs on all three dots per
device instead of only Layer 1's, so green dots get a green heartbeat
and red dots get a red heartbeat, matching what was asked for; grey/
unknown dots still blink for visual consistency but there's nothing
really "beating" about an unknown state.

## Not touched
sync_engine/*, core.py, threads.py, debug_logger.py, main.py, setup.py,
rect.py, scl_handlers/start_server_room.py, scl_handlers/start_server.py,
scl_handlers/shutdown_server.py, scl_handlers/_pid_lock.py,
icl_handlers/shutdown_server_instance.py,
icl_handlers/restart_server_instance.py (file kept, just unregistered).

## Why this can't affect the 11,000 files/hour sync throughput goal
Every new/changed code path here is either (a) Command Centre UI (its
own dedicated, tab-visible-only Firebase listeners, unchanged pattern
since CHANGES_v18/v19), or (b) a Layer 1/2 process-management action
that, by construction, never touches `sync_engine`, `thread_manager`
internals, or `_on_firebase_update()`/`_refresh_transfer_list()`. The
icl bridge only ever sends the exact same single-node Firebase write
the Command Centre already sent for these actions pre-v20; it doesn't
add polling load anywhere the sync engine runs.

## Known follow-ups (flagged, not silently decided)
1. `force_restart_server` no longer holds `_pid_lock` for its whole
   duration (the old version did) — it now delegates the start/relaunch
   step to `start_server.execute()`, which acquires/releases that same
   lock internally, and holding it around that call would deadlock.
   This reopens a narrow window where two near-simultaneous
   `force_restart_server` commands could both read "currently OFF" and
   both attempt to launch. Same class of race the original `_pid_lock`
   module exists to close for plain start commands; worth a proper fix
   (e.g. a second, cascade-specific lock file) if concurrent remote
   restarts of the same device are a realistic scenario.
2. `shutdown_layer1` / `force_shutdown` mark `/System_Telemetry/{device}`
   offline directly via a raw `db.reference(...).update()` rather than
   going through a shared helper — there wasn't an existing one to reuse
   (`initiator.py`'s own shutdown path, the `KeyboardInterrupt` handler
   at the bottom of `initiator.py`, does the same raw update inline).
   Worth consolidating into one shared "mark this device offline"
   function later if a third call site shows up.
3. No literal "restart the Layer 1 OS process" action exists (see §7) —
   flagged as a design question, not built, since it would need a
   supervisor/watchdog process wrapping `initiator.py` that doesn't
   exist in this codebase yet (same gap CHANGES_v18 already flagged for
   crash recovery in general).
