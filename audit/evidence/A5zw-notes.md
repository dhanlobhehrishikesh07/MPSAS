# C8: full read of tests, part 2 (10 files, 2529 lines)
Files: tests/test_calibration_section5c_ii.py, test_catch_up.py, test_concurrency_fix.py,
test_crash_recovery_process.py, test_engine_lifecycle.py, test_fleet_section3.py, test_gate_section2.py,
test_gate_section6a.py, test_gui_stop_controller.py, test_gui_stop_smoke.py. _crash_child.py read again.
Level: reading and simulated (Linux, clone at d3c869f, virtual display).
Product code was read only where a test needed it; that is not its full read.

## Results on unchanged code
147 tests passed in nine files. test_concurrency_fix.py gives pytest no tests; it passed as a script.
Whole folder without the GUI smoke test: 472 passed, 4 failed (F-001, F-002).

## Would the tests fail if the behaviour broke?
20 mutants (A5zw-mutants.txt): the related test file caught 7 and missed 13.
Of the 13, N03 is caught elsewhere (crash recovery test, lag case). The other 12 were missed by every test
file (A5zw-suite.txt) and by the GUI smoke test, run separately (A5zw-smoke.txt). N20 was "caught" only because the run hung.
The one crash-test failure under N14 cannot come from N14, because that test fakes the lease
functions (H._patch_fleet); taken as F-261.

## New findings
F-260, F-261, F-262 to F-265, F-267, F-268, F-270 (S3); F-266, F-269, F-271 to F-273 (S4).
Notes added to F-103 and F-106.

## Observations (no new row)
- test_gate_section6a convergence test computes the seed weight itself, so that assertion only checks the test's sum.
- test_end_run_is_not_called_when_the_engine_never_stopped_cleanly checks only that end_run is not called while running.
- _crash_child.py writes journal lines that no test reads.
- test_concurrency_fix.py patches firebase_client._fb_set, but inventory holds its own imported name.

## NOT CHECKED
Windows; real Drive or Firebase; how often the crash test fails on Windows; cause of the whole-folder aborts;
_crash_child.py was not run on its own.
