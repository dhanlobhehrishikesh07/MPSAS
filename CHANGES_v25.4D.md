# MPSAS v25.4D — Throttle Monitor Wired Into Startup

Companion: MPSAS_Section4_Split_Developer_Guide.docx, Section 4C rollout
step 6 (guide 4C.1). Unlike v25.4C ("documentation/process release, no
new runtime logic"), **this release changes runtime behavior.**

## What shipped

1. **`threads.py`** — `ServerThreadManager.start()` now calls
   `core.start_monitor(server_name)` right after the janitor thread is
   launched; `ServerThreadManager.stop()` now calls `core.stop_monitor()`
   symmetrically. This is guide 4C.1 step 3's "wire it into the app's
   normal startup path," previously deferred by v25.4C's own changelog.
   One monitor per server process (not per-project) — `LOCAL_GATES` /
   `TRANSFER_SEMAPHORE` are process-global, so `server_name` is passed
   as the Firebase project key for fleet quota.

2. **`gui.py` line 149** — title string bumped from `v25.3` to `v25.4C`
   (was stale since the v25.3 release; noted but not blocking in the
   real-hardware test guide).

## What deliberately did *not* ship

- **`ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT`** stays `False`.
- **`BASELINE_MBPS_LARGE`** stays `None`.

Both remain untouched on purpose — this release wires the *measurement
and Gate 4 sizing* path live, but leaves floor-breach enforcement
calibration exactly where v25.4B/4C left it, so the two can be watched
independently in the logs before enforcement is layered on.

## Status against CAUTION_REFERENCE.md rule #11

**Still OUTSTANDING, not CLEARED.** Rule #11 requires the 8-test
real-hardware protocol to have actually been run
(`MPSAS_Real_Hardware_Test_Guide.md`) before floor enforcement or fleet
coordination carry real traffic. Wiring `start_monitor()` into
`threads.py` here is the developer explicitly choosing to run that
protocol via normal day-to-day startup instead of the guide's manual
test-script invocation — not a substitute for running it. In
particular, the fleet-lease path (Tests 6/7) will not be exercised at
all unless two server instances are deliberately run against the same
Firebase project at least once; normal single-instance use will never
touch that code path.

**Do not flip `ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT` or set
`BASELINE_MBPS_LARGE`** until that's been done and rule #11 is
genuinely moved to CLEARED in `CAUTION_REFERENCE.md`, with a date and
what hardware/instance count was actually used.
