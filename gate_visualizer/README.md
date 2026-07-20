# MPSAS MultiGate Adaptive Throttling — Visual Simulator

Standalone Python/Tkinter app (stdlib only, **zero pip installs required**)
that parses MPSAS `server_debug.log` files (sender side, receiver side, or
both) and replays the MultiGate adaptive-throttling behaviour as an
interactive, speed-controllable pipeline simulation.

## Run it

```
python3 main.py
```

Requires Python 3.8+. On Linux, if Tkinter isn't already installed:
```
sudo apt-get install python3-tk
```
Windows/macOS python.org installers include Tkinter by default.

## Use it

1. Pick the **Sender** or **Receiver** tab.
2. Click **"Select server_debug.log..."** and choose the log file for that side.
   (The two tabs are fully independent — load one or both.)
3. Parsing runs in the background with a progress bar (large logs, 200MB+,
   take roughly 10–20 seconds). A summary popup confirms when it's ready.
4. Use the transport bar at the bottom:
   - **Play/Pause**, **step back/forward** one tick at a time
   - **Speed** dropdown: 0.25x up to 500x simulated time
   - **Seek bar**: drag to jump anywhere in the run
   - **Zoom +/-/reset** and click-drag to pan the pipeline view
5. Watch:
   - The **pipeline** at the top: each gate is a valve/knob (needle position
     + color = current_limit vs floor/ceiling; red flash = AIMD decrease,
     green = increase, blue = hold/cooldown). Droplets flowing through the
     pipe are real chunk samples (green = ok, red = failed). Downstream, the
     small-file pool vs large-payload pool split is shown.
   - The **gauge panel** below: live dials for every gate (current_limit,
     p95 latency, window fill, failures, cooldown, ewma/bootstrap/blended
     p95) plus tick-level derived numbers (gate4, fleet granted, large_target,
     files/hour, MB/s).
   - The **strip chart**: files-per-hour and MB/s across the whole run
     against the baseline floor, with a playhead synced to what you're
     watching.
   - The **event console**: a filterable, color-coded feed of decreases,
     probes, breaches, and calibration — revealed in simulated time as
     playback passes them, not dumped all at once.

## Project layout

```
main.py                  entry point
core/
  log_parser.py           universal regex parser (format-driven, not
                           hard-coded to any one run's numbers/gate set)
  models.py                plain-data containers (GateSnapshot, TickFrame, ...)
  sim_engine.py             play/pause/speed/seek/step playback clock
  debug_log.py               the tool's OWN debug log (separate from the
                              MPSAS logs it reads) -> logs/visualizer_debug.log
gui/
  app.py                   top-level window: Sender / Receiver tabs
  run_panel.py              per-tab: file picker, progress bar, wiring
  pipeline_canvas.py         gate knobs + pipe + droplet animation
  gauge_panel.py              circular gauge dials
  chart_canvas.py              fph/mbps strip chart
  console_panel.py              live event console
  controls_panel.py              playback transport bar
  theme.py                        shared colors/fonts
logs/                     the visualizer's own debug log lives here at runtime
```

## Notes

- The parser does not hard-code gate names, thresholds, or any specific
  run's numbers — it discovers gates from `[Gate:<name>] constructed ...`
  lines and pulls tick-summary fields generically via `key=value` scanning.
  Any log following the MultiGate developer reference's line format will
  parse correctly.
- Malformed/unrecognized lines are skipped without aborting the parse.
- The visualizer's own log (`logs/visualizer_debug.log`, rotating, 3×5MB)
  is separate from whatever `server_debug.log` you load — useful if the
  visualization itself misbehaves.
