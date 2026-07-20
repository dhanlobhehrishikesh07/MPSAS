"""
core/sim_engine.py

Drives "simulated time" through a ParsedRun: play/pause/speed/seek/step.
Pure logic -- no Tkinter here, so it's independently testable.

The engine tracks a floating "sim_time" measured in seconds since the run's
start_ts. Each wall-clock animation frame advances sim_time by
(wall_dt * speed_multiplier). The current tick index is whichever tick's
timestamp is the latest one <= start_ts + sim_time.
"""

from __future__ import annotations

import bisect
from typing import List, Optional

from .models import ParsedRun, TickFrame

SPEED_PRESETS = [0.25, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 500]


class SimEngine:
    def __init__(self, run: Optional[ParsedRun] = None):
        self.run: Optional[ParsedRun] = None
        self._tick_ts: List[float] = []
        self.sim_time = 0.0          # seconds elapsed since run.start_ts
        self.speed = 25.0
        self.playing = False
        if run is not None:
            self.set_run(run)

    # -- setup -----------------------------------------------------------
    def set_run(self, run: ParsedRun):
        self.run = run
        self._tick_ts = [t.ts - (run.start_ts or 0.0) for t in run.ticks]
        self.sim_time = 0.0
        self.playing = False

    @property
    def total_span(self) -> float:
        if not self.run:
            return 0.0
        return max(self.run.duration_s(), 0.001)

    # -- playback control --------------------------------------------------
    def play(self):
        if self.run:
            self.playing = True

    def pause(self):
        self.playing = False

    def toggle(self):
        self.playing = not self.playing

    def set_speed(self, speed: float):
        self.speed = max(0.01, speed)

    def seek_fraction(self, frac: float):
        frac = min(max(frac, 0.0), 1.0)
        self.sim_time = frac * self.total_span

    def seek_tick(self, tick_index: int):
        if not self.run or not self.run.ticks:
            return
        tick_index = min(max(tick_index, 0), len(self.run.ticks) - 1)
        self.sim_time = self._tick_ts[tick_index]

    def step(self, n_ticks: int):
        idx = self.current_tick_index()
        self.seek_tick(idx + n_ticks)

    def restart(self):
        self.sim_time = 0.0

    # -- advance -----------------------------------------------------------
    def advance(self, wall_dt: float):
        """Call every animation frame with the real elapsed seconds."""
        if not self.playing or not self.run:
            return
        self.sim_time += wall_dt * self.speed
        if self.sim_time >= self.total_span:
            self.sim_time = self.total_span
            self.playing = False

    # -- queries -------------------------------------------------------------
    def current_tick_index(self) -> int:
        """Index into run.ticks of the most recent tick at/ before sim_time."""
        if not self.run or not self.run.ticks:
            return -1
        i = bisect.bisect_right(self._tick_ts, self.sim_time) - 1
        return max(0, min(i, len(self.run.ticks) - 1))

    def current_frame(self) -> Optional[TickFrame]:
        idx = self.current_tick_index()
        if idx < 0 or not self.run:
            return None
        return self.run.ticks[idx]

    def fraction(self) -> float:
        if self.total_span <= 0:
            return 0.0
        return min(1.0, max(0.0, self.sim_time / self.total_span))

    def samples_in_window(self, window_before: float, window_after: float):
        """Samples (droplets) whose real offset-time falls within
        [sim_time - window_before, sim_time + window_after] -- used to decide
        what droplets should currently be animating on screen."""
        if not self.run:
            return []
        lo = self.sim_time - window_before
        hi = self.sim_time + window_after
        idx = self.current_tick_index()
        out = []
        # samples are attached to the tick frame in which they were flushed;
        # scan a small neighborhood of ticks around the current one.
        for j in range(max(0, idx - 1), min(len(self.run.ticks), idx + 2)):
            frame = self.run.ticks[j]
            base = frame.ts - (self.run.start_ts or 0.0)
            for s in frame.samples:
                # approximate each sample's offset as the tick's own ts since
                # individual sample timestamps cluster tightly before tick close
                off = s.ts - (self.run.start_ts or 0.0)
                if lo <= off <= hi:
                    out.append((off, s))
        return out
