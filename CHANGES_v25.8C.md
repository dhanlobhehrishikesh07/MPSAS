# MPSAS v25.8C — MultiGate Phase 1, Section 1F (Inbound download_pool Cutover)

Companion: `MPSAS_Phase1_Developer_Guide.docx`, Section 1F. Reference
`MultiGate_Status_and_Roadmap.docx`, Phase 1, Step 3.

This release is the sixth of Phase 1's eight sessions, and the one the
roadmap itself calls "the more urgent half" — before this release,
inbound was the *only* completely ungated dispatch path in MPSAS.
`sync_ops.py` (outbound, Section 1E, v25.8B) already had its per-chunk
concurrency bounded by a shared `ElasticWorkerPool`; `apply_ops.py`
still spawned one bare, fully-unbounded `threading.Thread` per incoming
file, no matter how many were already running. This release closes that
gap the same way outbound's was closed: a new, dedicated `download_pool`
that every inbound file CREATE now dispatches through.

## Issue addressed

`MultiGate_Status_and_Roadmap.docx` §1.2: `apply_ops.py:256` — "Zero
concurrency gate of any kind — fully unbounded." A burst of N
simultaneous inbound CREATE journal entries meant N raw OS threads,
unconditionally, regardless of device load, other in-flight transfers,
or any gate's derived limit. This was flagged as the single most urgent
row in the entire roadmap, more urgent than the outbound fix landed in
1E, precisely because it had no ceiling at all — not even a wrong one.

## Section landed

### 1F — `sync_engine/apply_ops.py`: inbound `download_pool` cutover

**New: `DOWNLOAD_POOL`.** A module-level `sync_engine.worker_pool.
ElasticWorkerPool` instance, `apply_ops.py`'s own module (see "Design
decision: where DOWNLOAD_POOL lives" below) — the third
`ElasticWorkerPool` instance in the codebase, after `TRANSFER_SEMAPHORE`
and `LARGE_PAYLOAD_SEMAPHORE` (both `state.py`, Sections 1C/1D). Unlike
those two, `DOWNLOAD_POOL` never had a pre-Phase-1 `threading.Semaphore`
call site to stay backward compatible with — `apply_ops.py` never used a
semaphore at all — so it is wired straight to `submit()` from day one.
No `acquire()`/`release()`/`with:` compatibility shim was needed or
added for this pool.

**Initial size:** `get_gate4_limit()` (`throttle_monitor.py`), per the
roadmap's explicit Step 3 instruction — "a rough proxy," not a
dedicated inbound gate (that decision is Phase 2, Step 5, once real
download-side baseline data exists to decide with). Wrapped in a
defensive `try`/`except ImportError` that falls back to
`config.DYNAMIC_MAX_LANES` — the exact value `get_gate4_limit()` itself
already returns before the monitor's first tick (see that function's
own docstring) — so a startup-ordering surprise degrades to "same
starting number, fetched a different way" rather than a crash. See the
design-decision note below for why this import is safe in every real
startup path and should not need the fallback in practice.

**Dispatch-site change, `_apply_create_file_body()`:** the bare
```python
threading.Thread(target=_download_file_chunks, args=(...),
                  daemon=True, name=f"Download-{file_uuid[:8]}").start()
```
is replaced with
```python
DOWNLOAD_POOL.submit(_download_file_chunks, project, file_uuid,
                      staging_path, local_path, file_meta["total_chunks"],
                      file_meta["checksum"], gsid, meta)
```
Nothing else in `_apply_create_file_body()` changed. In particular, per
the guide's explicit scope:

- `get_or_create_ready_event(file_uuid)` still runs immediately before
  this call, unchanged — the Surgery 1 ordering guarantee ("never a
  window where the download thread could ask for an event that doesn't
  exist yet") holds exactly as before, since `submit()` is
  fire-and-forget and non-blocking: it cannot reorder relative to the
  caller, it can only delay when `_download_file_chunks` actually
  *starts running* if every pool worker is currently busy. That delay
  is the intended effect of having a ceiling at all, and it cannot
  reopen the ready-event race because the event is already created
  before `submit()` is ever called.
- The corruption-retry path (`_quarantine_and_retry_corrupted_file`) and
  its ownership of the `_APPLYING_UUIDS` guard are untouched — it calls
  `_apply_create_file_body()` directly, which now goes through
  `DOWNLOAD_POOL.submit()` the same as the first-attempt path, with no
  special-casing needed.
- The **inner**, per-chunk `ThreadPoolExecutor(max_workers=5)` inside
  `_download_file_chunks()` (used to download a single file's own
  chunks in parallel) is untouched — out of scope for this section, per
  the guide's explicit text: 1F's scope is the *outer*, per-file
  dispatch site only. (This is the mirror image of 1E, where the
  *outer* per-file `threading.Thread` in `sync_ops.py` was untouched
  and the *inner* per-chunk executor was the one rewired — outbound and
  inbound have the ceiling in the opposite layer relative to each
  other, because that's where each side's actual raw-thread-per-file
  problem lived.)

### Design decision: where `DOWNLOAD_POOL` lives

The guide left this open: "module-level, e.g. in `state.py` or
`apply_ops.py`'s own module — decide and document which, matching the
L1-ownership convention noted in `state.py`'s own docstring." Decision:
**`apply_ops.py`'s own module, not `state.py`.**

`TRANSFER_SEMAPHORE` / `LARGE_PAYLOAD_SEMAPHORE` live in `state.py`
because state.py is L1 and *both* their callers — `sync_ops.py`
(submits) and `throttle_monitor.py` (resizes) — need to reach them,
with neither of those two modules importing the other. `DOWNLOAD_POOL`
will eventually have the same two-caller shape (`apply_ops.py` submits,
`throttle_monitor.py` resizes it in Section 1G), but `state.py` cannot
be the home this time: `throttle_monitor.py` already does
`from .state import (LOCAL_GATES, resize_transfer_semaphore, ...)` at
its own top level — so `state.py` importing
`throttle_monitor.get_gate4_limit()` at `DOWNLOAD_POOL`'s construction
time would be a genuine import cycle (`state` → `throttle_monitor` →
`state`), not just an awkward one.

`apply_ops.py` has no such problem in either direction, confirmed by
grep before writing this code: `throttle_monitor.py` does not import
`apply_ops.py` anywhere today, and `sync_engine/__init__.py`'s own
import order already loads `throttle_monitor.py` (around line 49)
*before* `apply_ops.py` (around line 89) — so `apply_ops.py`'s
module-level `from .throttle_monitor import get_gate4_limit` resolves
against an already-fully-loaded module on every real startup path.
Verified directly (not just reasoned about): `import
sync_engine.apply_ops` in isolation, then `import
sync_engine.throttle_monitor` afterward, both succeed cleanly, and
`sync_engine.apply_ops.DOWNLOAD_POOL.current_limit` reads correctly
immediately after import.

**Flagged for Section 1G:** when that session adds
`throttle_monitor.py`'s resize call for this pool, it should import
`DOWNLOAD_POOL` (or a `resize_download_pool()` wrapper) *from*
`apply_ops.py` — not the reverse — to keep this a one-way edge
(`apply_ops` → `throttle_monitor`), the same shape `sync_ops.py`
already has with `state.py`'s resize functions. This is called out
in-line in `apply_ops.py`'s own Section 1F comment block so 1G's
session doesn't have to re-derive it.

## What does NOT change in this release

- The inner per-chunk `ThreadPoolExecutor(max_workers=5)` inside
  `_download_file_chunks()` — untouched, see above.
- `_write_chunk_with_backoff()`, the 6C bounded-retry/circuit-breaker
  logic, and `_quarantine_and_retry_corrupted_file()`'s retry-count
  bookkeeping — byte-for-byte unchanged.
- The `_APPLYING_UUIDS` guard (`_try_start_apply` / `_finish_apply`)
  and its ownership-handoff rule between a first attempt and a
  corruption-triggered retry — unchanged.
- `sync_ops.py`, `state.py`, `throttle_monitor.py` — untouched in this
  release. `throttle_monitor.py`'s tick loop still resizes only
  `TRANSFER_SEMAPHORE` and `LARGE_PAYLOAD_SEMAPHORE`; `DOWNLOAD_POOL`
  is not yet resized by anything after its one-time construction —
  that wiring is Section 1G, next.
- The `sync_engine.worker_pool.ElasticWorkerPool` /
  `sync_engine.thread_registry.ThreadRegistry` public API — unchanged;
  this release is purely a new caller of the fixed-shape `submit()`
  method 1B froze, exactly like 1E was.
- The three real AIMD gates, `calibration.py`, `gate.py`'s
  `GateSpec`/`GATE_TABLE`, and fleet lease/cooldown/heartbeat logic —
  all untouched, same as every prior release in this series.

## Modified files

- `sync_engine/apply_ops.py` — new `DOWNLOAD_POOL` module-level block
  (with its `_initial_download_pool_limit()` helper) inserted after the
  socket-batching globals and before `_apply_create_folder()`;
  `_apply_create_file_body()`'s dispatch call only. No other function in
  this file was touched. Import list updated: `DYNAMIC_MAX_LANES` added
  from `.config`; `ElasticWorkerPool` added from `.worker_pool`.
  `threading` and `concurrent.futures.ThreadPoolExecutor`/`as_completed`
  remain imported and used elsewhere in the file (the inner per-chunk
  executor, `threading.Timer` unmark calls, `_APPLYING_UUIDS_LOCK`,
  etc.) — neither import was removed.

## New files

- `tests/test_apply_ops_section1f.py` — Section 1F acceptance tests
  (see below).

## Tests

New, this release — `tests/test_apply_ops_section1f.py`:

```
tests/test_apply_ops_section1f.py ............................ 3/3
```

Drives the real `apply_ops._apply_create_file()` →
`_apply_create_file_body()` → `DOWNLOAD_POOL.submit()` →
`_download_file_chunks()` path end to end, with `get_drive_service`,
`drive_download_chunk`, `get_local_inventory`, `save_local_inventory`,
`_uuid_to_local_path_from_inv`, and `mark_transfer_server_done`
monkeypatched at the `apply_ops` module level (same convention
`tests/test_apply_ops_section6c.py` and `tests/test_sync_ops_section1e.py`
already use), and real `Gate` objects installed into `state.LOCAL_GATES`:

- `test_dispatch_uses_pool_submit_not_bare_thread` — confirms the old
  `threading.Thread(target=_download_file_chunks, ...)` call site is
  genuinely gone (a spy on `threading.Thread.__init__` proves it is
  never constructed with that target), and that a spy substituted for
  `DOWNLOAD_POOL` receives exactly one `submit()` call, targeting
  `_download_file_chunks` with `(project, file_uuid, ...)` as its
  leading args.
- `test_ready_event_created_before_pool_submit` — the guide's explicit
  ordering warning, reproduced as an assertion: records the call order
  of `get_or_create_ready_event()` and `DOWNLOAD_POOL.submit()` and
  confirms the event is always created first.
- `test_concurrency_bounded_by_download_pool_limit` — **the guide's own
  required new test, verbatim from its Acceptance Check wording**: 9
  synthetic inbound file CREATEs fired through the real dispatch path
  against a test-local `ElasticWorkerPool` resized to `limit=3` (its
  own `ThreadRegistry()`, isolated from the shared process-wide
  registry); a concurrency probe around the fake chunk-download call
  confirms `max_active <= 3` across all 9 files, with a sanity check
  (`max_active > 1`) so the ceiling assertion isn't vacuous, plus a
  content check that every file's downloaded bytes match what was
  submitted (confirms the pool cutover didn't silently corrupt or drop
  a file along the way).

Section 1F's own Acceptance Check, re-run unmodified:

```
tests/test_apply_ops_section6c.py .......................... 6/6
```

Full existing regression suite re-run after this change:

```
tests/test_apply_ops_section1f.py ........................... 3/3  (new, this release)
tests/test_apply_ops_section6c.py ........................... 6/6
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
tests/test_throttle_monitor_section4b.py ....................... 8/8
tests/test_throttle_monitor_section6b.py ....................... 5/5
tests/test_throttle_monitor_section7a.py ....................... 6/6
tests/test_throttle_monitor_section7b.py ...................... 11/11
tests/test_throttle_monitor_section7c.py ....................... 8/8
tests/test_units_section5b_ii.py ............................... 4/4
tests/test_worker_pool.py ...................................... 10/10
```

**Zero regressions**, full suite, this pass. As a specific check on the
one test with previously-documented real-wall-clock flakiness
(`tests/test_apply_ops_section6c.py::test_reference_hardware_regression_
end_to_end`, called out in `CHANGES_v25.7F.md`, `CHANGES_v25.8A.md`, and
`CHANGES_v25.8B.md`): re-ran it 5x in isolation this session — 4 passed,
1 failed (`got 2 [disk_io failures], expected 1`) — the same
timing-dependent pattern as every prior release, and, as before,
confirmed unrelated to this section's own change: that test drives
`_download_file_chunks()` directly on its own `threading.Thread`, never
going through `_apply_create_file_body()` or `DOWNLOAD_POOL` at all, so
nothing this release touched is in its call path.

## Sequencing / what's next

Per `MPSAS_Phase1_Developer_Guide.docx` §3, 1F depended only on 1B
(landed in v25.8A) — done. The guide notes 1F "does not require
1C/1D/1E to be done first, since it's a separate pool instance," but
per the roadmap's stated order ("outbound before inbound, so the
pattern is proven once") it was still attempted after 1E, as v25.8B's
own closing line specified. Next action, per the guide's own closing
line for this section:

**Begin Section 1G — tick-loop resize hook (`throttle_monitor.py`).**

Per the guide: add one resize call for `DOWNLOAD_POOL` alongside the
existing two (`resize_transfer_semaphore(get_gate4_limit())` and
`resize_large_payload_semaphore(large_target)`) near
`throttle_monitor.py`'s tick-end block — using the same
`get_gate4_limit()` proxy this section already uses for the *initial*
value, now turned into an *ongoing* resize every tick. Per this
release's design-decision note above, 1G's import of `DOWNLOAD_POOL`
should come *from* `apply_ops.py`, not the reverse, to avoid
reintroducing the exact import-cycle risk this release specifically
designed around.
