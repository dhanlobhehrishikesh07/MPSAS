# A5 part 24 notes: Section 7 guide, read in full

## Guide rules against code
- 7C.2/7C.3 dirty probe reverts, bounded blast radius: the probe checks only the fleet cooldown, not a local
  decrease, so it can double a limit that was just halved: F-139 (simulated).
- 7A.3 the limit grows while recent chunks succeed: one clean window keeps raising it with no new samples: F-140
  (simulated). F-004 is the decrease side of the same stale window.
- 7C.4 test 3 a clean probe becomes the new baseline: the next limit is the same with and without the probe: F-141
  (simulated). The 7C test file has no test for this row (reading).
- Section 3 and the closing text, only the small pool changes: the probed value also sizes the download, download
  chunk and dispatch pools (A5x-results.txt, part 1). Shared sizing is already F-015, so no new row.

## Already recorded (not repeated)
Probe above the fleet lease, and doubling in one tick (against E-04) F-013; probe held through a cooldown F-087;
veto compares a rate with a lane count F-003; admission not fed by transfer results F-011.

## Tests
tests/test_throttle_monitor_section7a.py 6/6, 7b.py 11/11, 7c.py 8/8 pass (run as scripts). None catches F-139 to F-141.
