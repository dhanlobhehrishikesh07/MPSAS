# A5 part 23 notes: Section 6 guide, read in full
## Guide rules against code
- 6A.3 no step at 20 samples: does not hold. A mean (EWMA) is replaced by a 95th percentile: F-134 (simulated).
- 6B.2 report each leg to its own gate: upload reports the network result as the disk result: F-135 (simulated).
- 6B.3 probe: failures are reported with 0 ms and lower the latency estimate: F-136 (simulated). The probe runs
  inside the monitor tick (reading, _run_tick calls it directly): F-137 (LEAD, stall length not measured).
- 6C.3 worst case 15.5 s: five attempts have four waits, 7.5 s: F-138 (calculation and simulated).
- 6C bounded attempts and missing-folder fast exit: match the code (reading).
## Already recorded (not repeated)
One PermissionError abandons a chunk F-085; network retries on download F-020; mixed transfer sizes in one window
(includes probe samples) F-025; large pool near 1 F-017; probe never-fires test gap F-108.
