# A5 part 5 notes
- Parser: lines written by the real Gate class and debug_logger were parsed; gate, limit, window and DECREASE came through.
  The two tick lines in that check were typed by hand in the emitter's format. Calibration, breach and fleet lines: not run.
  This check was run by hand and is not in A5e_checks.py.
- F-058, by reading: test_reconciliation_race's pruner repeats the pruning loop under the module lock;
  test_inventory_throughput_comparison times two loops written in the test.
