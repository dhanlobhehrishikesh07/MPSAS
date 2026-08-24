# MPSAS v25.8D — MultiGate Phase 1, Section 1G (Tick-Loop Resize Hook)

Companion: `MPSAS_Phase1_Developer_Guide.docx`, Section 1G. Reference
`MultiGate_Status_and_Roadmap.docx`, Phase 1, Steps 3-4.

This release is the seventh of Phase 1's eight sessions, and the one
that turns Section 1F's one-time, server-start-only sizing of
`DOWNLOAD_POOL` into an ongoing, live resize — the same treatment
`throttle_monitor.py` has given `TRANSFER_SEMAPHORE` and
`LARGE_PAYLOAD_SEMAPHORE` since Section 1E/v25.8B. Before this release,
`DOWNLOAD_POOL` had a real concurrency ceiling (Section 1F closed that
gap), but that ceiling was frozen at whatever `get_gate4_limit()`
returned at the moment `apply_ops.py` was first imported — it never
tracked the gates' live, AIMD-derived state afterward. This release
closes that remaining piece.

## Issue addressed

`MultiGate_Status_and_Roadmap.docx`, Phase 1, Step 3's own wording:
"size initial value off `get_gate4_limit()` as a rough proxy" — a
proxy for the *initial* value only, with Step 4 ("re-run the existing
8-test protocol") implicitly assuming an ongoing resize would exist by
the time Phase 1 as a whole is done. `MPSAS_Phase1_Developer_Guide.docx`
Section 1G makes this explicit: "closes Step 3's 'size initial value
off `get_gate4_limit()`' into an ongoing resize, not just a one-time
proxy at startup."

## Section landed

### 1G — `sync_engine/throttle_monitor.py`: `DOWNLOAD_POOL` tick-loop resize

**New: one resize call, alongside the existing two.** `_run_tick()`'s
tick-end block already called:

```python
resize_transfer_semaphore(get_gate4_limit())
...
resize_large_payload_semaphore(large_target)
```

This release adds a third call immediately after those two:

```python
from .apply_ops import resize_download_pool
resize_download_pool(get_gate4_limit())
```

Same proxy Section 1F already used for the pool's one-time initial
size (`get_gate4_limit()`), now applied every tick instead of once at
import time. Per the guide's explicit instruction, this section does
**not** design a real, dedicated inbound target — that decision stays
Phase 2, Step 5, once real download-side baseline data exists to
decide with.

**New: `apply_ops.resize_download_pool(new_limit)`.** A thin, named
wrapper around `DOWNLOAD_POOL.resize()`, added to `apply_ops.py` rather
than having `throttle_monitor.py` call `DOWNLOAD_POOL.resize()`
directly. Two reasons, both already flagged in `CHANGES_v25.8C.md`'s
"Flagged for Section 1G" note:

1. Naming/shape symmetry with `resize_transfer_semaphore()` /
   `resize_large_payload_semaphore()` (`state.py`) — same
   "returns the new lane count, never resizes below 1" contract,
   satisfied here by forwarding straight to
   `ElasticWorkerPool.resize()`, which already enforces that floor
   internally (see `worker_pool.py`).
2. A stable import target: `throttle_monitor.py` imports
   `resize_download_pool` **from** `apply_ops.py`, never the reverse —
   preserving the one-way edge (`apply_ops` → `throttle_monitor`)
   Section 1F's own design-decision note called for.

### Design decision: the import stays lazy, not just one-way

The guide's own text for this section only says "import `DOWNLOAD_POOL`
(or a `resize_download_pool()` wrapper) *from* `apply_ops.py`," which
by itself would suggest adding it to `throttle_monitor.py`'s existing
top-level import block, alongside `from .state import
resize_transfer_semaphore, resize_large_payload_semaphore, ...`.

That would reintroduce the exact problem Section 1F's placement
decision was designed around. `apply_ops.py`'s
`_initial_download_pool_limit()` already does `from .throttle_monitor
import get_gate4_limit`, and while that import is itself lazy
(function-local, not at `apply_ops.py`'s own top level), a **top-level**
`from .apply_ops import resize_download_pool` added to
`throttle_monitor.py` would still make the pair genuinely
load-order-sensitive: if anything ever changed `sync_engine/__init__.py`'s
import order so `apply_ops.py` loaded before `throttle_monitor.py`,
Python would begin importing `apply_ops.py`, hit
`_initial_download_pool_limit()`'s call to `ElasticWorkerPool(...)` at
module level, which calls the function, which does `from
.throttle_monitor import get_gate4_limit` — triggering a fresh import
of `throttle_monitor.py`, which would now hit a top-level `from
.apply_ops import resize_download_pool` pointed at a module that is
*currently being imported and not yet fully initialized*. That is a
real `ImportError` (partially-initialized module has no attribute
`resize_download_pool`), not a hypothetical one.

**Decision: the import in `throttle_monitor.py` stays function-local,
inside `_run_tick()` itself** — `from .apply_ops import
resize_download_pool` is the first line of the new Section 1G block,
executed on every tick rather than once at module load. This has no
meaningful runtime cost (Python resolves an already-imported module
via `sys.modules`; it is not a disk read or a re-execution of
`apply_ops.py`'s module body), and it means the safety of this wiring
no longer depends on `sync_engine/__init__.py`'s import order at all —
by the time any tick fires, `start_monitor()` has already run, which
means every module in the package has already finished loading,
regardless of order. Confirmed directly: `sync_engine/__init__.py`'s
import order was NOT changed in this release, and was not relied upon
being kept in place going forward.

## What does NOT change in this release

- `resize_transfer_semaphore()`, `resize_large_payload_semaphore()`,
  and their call sites — byte-for-byte unchanged; this release only
  adds a third call after them.
- `DOWNLOAD_POOL`'s own construction, `_initial_download_pool_limit()`,
  and the dispatch call in `_apply_create_file_body()`
  (`DOWNLOAD_POOL.submit(...)`) — all untouched, Section 1F's code as-is.
- The 5C‑i proportional-cap logic, the 7C headroom probe, and every
  other piece of `_run_tick()`'s existing gate-derivation chain —
  Section 1G's new block is appended after `large_target`'s resize
  call and reads `get_gate4_limit()` fresh, without altering how that
  value itself is derived earlier in the same tick.
- `sync_ops.py`, `state.py` — untouched in this release.
- The `ElasticWorkerPool.resize()` contract itself (grow immediate,
  shrink absorbs in the background, never below 1) — unchanged;
  `resize_download_pool()` is a pure pass-through.
- Fleet lease/cooldown/heartbeat logic, the three real AIMD gates, and
  `calibration.py` — untouched, same as every prior release in this
  series.

## Modified files

- `sync_engine/throttle_monitor.py` — module docstring: new "Section 1G
  (this release)" note explaining the lazy-import decision above.
  `_run_tick()`'s own docstring: added step "3c." New code: one
  function-local import + one resize call, inserted immediately after
  the existing `resize_large_payload_semaphore(large_target)` line.
  Tick-end debug log line: added `download_pool_target=` for
  observability, same style as the existing `large_target=` field.
- `sync_engine/apply_ops.py` — new `resize_download_pool(new_limit)`
  function, immediately after `DOWNLOAD_POOL`'s construction. Updated
  the `DOWNLOAD_POOL` startup `log.info(...)` line and two block
  comments (the Section 1C/1D-era design-decision note, and the
  "Flagged for Section 1G" note) to record that this section has now
  landed — no logic in either comment's surrounding code was touched.

## New files

- `tests/test_throttle_monitor_section1g.py` — Section 1G acceptance
  tests (see below).

## Tests

New, this release — `tests/test_throttle_monitor_section1g.py`:

```
tests/test_throttle_monitor_section1g.py .............................. 4/4
```

The guide's own Acceptance Check for this section, verbatim: "A tick
with a shrinking gate4 value visibly resizes all three pools without
the tick loop's own timing (5s cadence) drifting." Split into four
tests, driving the real `throttle_monitor._run_tick()` directly (same
entry point `tests/test_throttle_monitor_section7c.py` etc. already
use), with `fleet_client` patched to an always-available, uncapped
lease and `apply_ops.DOWNLOAD_POOL` monkeypatched to either a spy or a
real, test-local `ElasticWorkerPool`:

- `test_download_pool_resized_every_tick` — a spy pool's `resize()` is
  called exactly once per tick, with `get_gate4_limit()`'s current
  value, on two consecutive ticks (proves this is an ongoing resize,
  not Section 1F's one-shot proxy).
- `test_shrinking_tick_resizes_all_three_pools` — grows `gate4` over
  several clean ticks, then forces a real multiplicative-decrease with
  a failing admission window, and confirms `TRANSFER_SEMAPHORE`,
  `LARGE_PAYLOAD_SEMAPHORE`, and the spy `DOWNLOAD_POOL` were all
  resized to reflect the same shrinking tick.
- `test_download_pool_resize_does_not_block_tick` — uses a REAL
  `ElasticWorkerPool` (50 workers) as `DOWNLOAD_POOL`, forces a hard
  shrink on a tick, and asserts `_run_tick()` returns in well under a
  second — the "resize call cannot stall the tick" half of the
  Acceptance Check, exercised through `throttle_monitor.py`'s actual
  call site rather than `worker_pool.py`'s own unit tests.
- `test_no_top_level_apply_ops_import_in_throttle_monitor` — parses
  `throttle_monitor.py` with `ast` and asserts no module-level
  `ImportFrom`/`Import` statement references `apply_ops`, while
  confirming the expected lazy, function-local
  `from .apply_ops import resize_download_pool` line does exist
  somewhere in the file. Locks in this release's own design decision
  above as a regression test, not just a comment.

Full existing regression suite re-run after this change:

```
tests/test_apply_ops_section1f.py ............................. 3/3
tests/test_apply_ops_section6c.py ......................... 5-6/6  (see note below)
tests/test_calibration_section5a.py ........................ 12/12
tests/test_calibration_section5c_ii.py ..................... 10/10
tests/test_concurrency_fix.py ................................ PASS
tests/test_fleet_section3.py ................................ 15/15
tests/test_gate_section2.py .................................... 9/9
tests/test_gate_section6a.py .................................... 5/5
tests/test_pool_split_section5c_i.py ........................ 18/18
tests/test_surgery.py ......................................... PASS
tests/test_sync_ops_section1e.py ............................... 6/6
tests/test_thread_registry.py ............................... 13/13
tests/test_throttle_monitor_section1g.py ....................... 4/4  (new, this release)
tests/test_throttle_monitor_section4b.py ....................... 8/8
tests/test_throttle_monitor_section6b.py ....................... 5/5
tests/test_throttle_monitor_section7a.py ....................... 6/6
tests/test_throttle_monitor_section7b.py ...................... 11/11
tests/test_throttle_monitor_section7c.py ....................... 8/8
tests/test_units_section5b_ii.py ............................... 4/4
tests/test_worker_pool.py ...................................... 10/10
```

**Zero regressions from this section's own change.** As a specific
check on the one test with previously-documented real-wall-clock
flakiness (`tests/test_apply_ops_section6c.py::
test_reference_hardware_regression_end_to_end`, called out in
`CHANGES_v25.7F.md`, `CHANGES_v25.8A.md`, `CHANGES_v25.8B.md`, and
`CHANGES_v25.8C.md`): re-ran it 5x in isolation this session — 4
passed, 1 failed (`got 2 [disk_io failures], expected 1`), the same
timing-dependent pattern as every prior release. Confirmed unrelated to
this section's change for the same reason as before: that test drives
`_download_file_chunks()` directly on its own `threading.Thread`, never
going through `_run_tick()`, `resize_download_pool()`, or
`DOWNLOAD_POOL` at all, so nothing this release touched is anywhere in
its call path.

## Sequencing / what's next

Per `MPSAS_Phase1_Developer_Guide.docx` §3, 1G depends only on 1F
(landed in v25.8C) — done. Next action, per the guide's own closing
line for this section:

**Begin Section 1H — re-run + extend the 8-test protocol.**

Per the guide: re-run the existing 8-test suite end-to-end (unchanged
pass conditions) against the full Section 1A-1G code, not just each
prior section's own isolated unit tests, and add the two new test
categories the roadmap names explicitly — resize-under-load (pool
resized while transfers are in flight) and download-baseline (inbound
throughput/concurrency with `DOWNLOAD_POOL`, since none existed before
Phase 1). A full combined pass of that suite is what unblocks Phase 2
(dedicated inbound gate) and Phase 3 (real hardware verification), per
`MULTIGATE_STATUS_AND_ROADMAP.md`.
