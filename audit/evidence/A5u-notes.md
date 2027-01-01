# A5 part 21 notes: four throttling guides, read in full
## Guide rules against code
- One slow sample must not lower a limit: holds (simulated, A5u-results.txt). Two slow samples halve it.
- Calibration must check the fleet cooldown first (2.4): the check gets no project, so it always says no
  (reading; calibration.py _fleet_cooldown_active, state.py calls run_startup_calibration() with nothing): F-126.
- Fleet metrics carry success_rate (3.2): the only caller of write_heartbeat sends files_per_hour: F-127 (reading).
- Disk reserve of 2x the largest expected file (2.3): no caller gives the size, so it is 200 MB, reserve 400 MB,
  whatever is being transferred: F-128 (reading).
- A dead device's tokens return within 2 x tick (3.6, test 7): reclaim runs every 6th tick: F-129 (reading and
  calculation; the test-guide side of this is F-117).
## Already recorded (not repeated)
429/503 gate and cooldown F-007, F-019; resume jitter F-012; refill F-005; lane formula F-017; large baseline
F-018; tests without success and accuracy assertions F-102.
