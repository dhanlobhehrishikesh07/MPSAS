# MPSAS v22 — changelog

Multi-Portable Server System & Architecture (formerly "One Click Server").
Two things landed together in this release: the Command Centre bug fixes,
and the sci-fi redesign rolled out across the whole app.

## Bug fixes

1. **Remote "Layer 3 · Start" silently failing**
   `icl_handlers/start_server_instance.py` fell back to
   `thread_manager.server_name`, which is `""` on any device that has
   never started Layer 3 locally — exactly the devices you'd want to
   remote-start. `icl_loader.py` now injects the listening device's own
   identity into `args["_device_name"]`, and the handler falls back to
   that when nothing else is available. First-time remote start now
   works the same as a first local start.

2. **"Refresh list" freezing the GUI**
   `command_center.telemetry_snapshot()` is a network round-trip to
   Firebase and was being called directly on the Tk main thread, so the
   whole window froze until it returned. The fetch now runs on a
   background thread; `_cc_apply_device_list()` does the actual widget
   rebuild back on the main thread via `self.after(0, ...)`.

3. **No visibility into command results**
   Every command wrote a `result_msg` back to Firebase, but the GUI only
   ever showed a bare status word. Added a **Command Log** panel to
   Command Centre: every status transition (pending → in_progress →
   completed/failed) is now logged with timestamp, device, action,
   level (scl/icl), and the actual message.

4. **Auto-refresh toggle removed**
   Live updates to the device list are policy now, not a per-user
   preference — a shared, centralized control surface shouldn't go
   stale because someone flipped a switch on one machine. The toggle
   button is gone; "Refresh list" stays for forcing an out-of-band
   resync, and no longer blocks the UI (see #2).

5. **Steady status dots instead of blinking**
   The old blink only fired reactively, once per real Firebase
   heartbeat write (tens of seconds apart) — so it read as static most
   of the time. Replaced with `_cc_blink_tick()`, a self-driving
   animation loop fully decoupled from network activity: it reads the
   last known color for each dot and alternates brightness on a fixed
   local cadence, like a heartbeat monitor. Zero Firebase reads, zero
   effect on Layer 3 throughput — pure local widget recoloring, and only
   runs while the Command Centre tab is visible.

## Redesign

- Renamed **MPSAS — Multi-Portable Server System & Architecture**
  throughout (window title, header, log banners); all "Phase 2"
  labeling removed.
- New palette: deep navy/graphite base with one signature accent
  (cyan-teal) instead of the old GitHub-dark blue/green mix. Amber for
  in-progress, coral-red for failed/destructive — applied globally, so
  every tab inherited the new colors immediately.
- New signature motif: restrained HUD-style corner brackets
  (`_bracket()` in gui.py) on every major panel across all six tabs —
  Dashboard, Servers, Projects, Sync, Command Centre, Debug Log. No
  glow, no animation on the brackets themselves — kept deliberately
  quiet per design review.
- Command Centre's "LIVE" indicator now breathes in sync with the same
  ambient blink loop that drives the heartbeat dots, instead of being a
  separate effect.
- Design direction was mocked up first (`mpsas_v22_mockup.html`) and
  approved before being built into the live Tkinter app.

## Scope note

This pass reused every tab's existing layout and functionality — the
bracket motif and palette were applied consistently across Dashboard,
Servers, Projects, and Sync without changing their structure or
behavior. Command Centre additionally got a full layout pass (metrics
cards, command log panel, live indicator) since it was the tab the bugs
were in. Debug Log keeps its full-bleed console look by design — a log
console reads better edge-to-edge than boxed in a bracketed panel.
