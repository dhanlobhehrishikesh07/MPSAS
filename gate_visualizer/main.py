#!/usr/bin/env python3
"""
MPSAS MultiGate Adaptive Throttling -- Visual Simulator
==========================================================

Standalone Python/Tkinter application (stdlib only -- no third-party
dependencies) that parses MPSAS "server_debug.log" files -- sender side,
receiver side, or both -- and replays the MultiGate adaptive-throttling
behaviour as an interactive, speed-controllable pipeline simulation:

  * 5 AIMD gates (admission, bandwidth, disk_io, api_quota, concurrency)
    drawn as pipeline valves/knobs whose rotation + color encode
    current_limit vs floor/ceiling and increase/decrease/cooldown state.
  * Chunk-level "droplets" flowing through the pipe (green = ok,
    red = failed), fed straight from record_sample() log lines.
  * The small-file pool / large-payload pool split downstream of gate4.
  * Live gauges for every gate metric (current_limit, p95 latency,
    window fill, failures, cooldown, ewma/bootstrap/blended p95).
  * A files-per-hour / MB/s strip chart across the whole run, with a
    synced playhead.
  * A filterable event console (decreases, probes, breaches,
    calibration) revealed in sim-time as playback passes them.
  * Full playback transport: play/pause, step, 11 speed presets
    (0.25x - 500x), drag-to-seek, zoom in/out/reset + pan on the
    pipeline view.

Run:
    python3 main.py

The log parser (core/log_parser.py) is driven entirely by the message
patterns documented in the MultiGate developer reference -- it does not
hard-code any particular run's numbers, gate set, or file paths. Point it
at any compatible server_debug.log.
"""

import sys

from core.debug_log import get_logger
from gui.app import App


def main():
    logger = get_logger()
    try:
        app = App(logger)
        app.mainloop()
    except Exception:
        logger.exception("Fatal error in main loop")
        raise
    finally:
        logger.info("Application shut down")


if __name__ == "__main__":
    main()
