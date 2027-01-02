# C7: full read of tests, part 1 (8 files, 2362 lines)
Files: tests/_crash_child.py, conftest.py, test_6d5_fixes.py, test_apply_ops_section1f.py, 1i, 6c, staging,
test_calibration_section5a.py.
Level: reading. Simulated: A5zv_mutants.py (A5zv-mutants.txt), A5zv_checks.py (A5zv-results.txt), Linux.
Baseline: 48 tests of the six test files passed; the five script-style files also passed when run directly.
Product code was read only where a test needed it; that is not its full read.
## Would the tests fail if the behaviour broke?
31 one-change mutants: 28 caught, 3 survived (M02, M23, M29). M02 is caught in some runs only.
## New findings
F-258 (S3); F-256, F-257, F-259 (S4). F-110 changed from LEAD to CONFIRMED.
## Already recorded, seen again
F-002 (the 6C end-to-end test can fail by a race; its name in M12 to M15 results is not proof by itself).
## Observations (no new row)
- The 1I ThreadPoolExecutor test checks only names in the module; the concurrency tests cover the behaviour.
- The blob size test repeats the formula of the code.
- _crash_child.py: the fake writes journal lines before it replaces the remote state, although it calls this one
  atomic write. Check with its parent test in C8.
- conftest.py isolates only the stop status files.
## NOT CHECKED
Windows; real Drive or Firebase; _crash_child.py was not run on its own (its parent test is in C8).
