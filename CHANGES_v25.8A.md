# MPSAS v25.8A — MultiGate Phase 1, Sections 1A–1D (Concurrency-Dispatch Substrate)

Companion: `MPSAS_Phase1_Developer_Guide.docx`, Sections 1A–1D. Reference
`MultiGate_Status_and_Roadmap.docx`, Phase 1, Steps 1–2.

This release is the first four of Phase 1's eight sessions. It builds the
new persistent-worker-pool substrate and wires both existing small-file/
large-payload pools onto it — **it deliberately does not yet change any
real dispatch behavior.** `sync_ops.py` and `apply_ops.py` are untouched
in this release; the raw `ThreadPoolExecutor(max_workers=5)` per file
(outbound) and the fully-unbounded `threading.Thread` per file (inbound)
described in `MultiGate_Status_and_Roadmap.docx` §1.2 are both still
exactly as they were. That cutover is Sections 1E (outbound) and 1F
(inbound), each its own dedicated future session per the guide's
"session-sized work breakdown" — see `MPSAS_Phase1_Developer_Guide.docx`
§2 for why those are deliberately not bundled into this release.

## Issue addressed

`MultiGate_Status_and_Roadmap.docx` §1.2, the two highest-priority rows:
outbound dispatch has no concurrency ceiling of its own (the gate is
checked too late, at line 246, and only wraps a `ThreadPoolExecutor` that
still spawns fresh OS threads per file), and inbound dispatch has *zero*
concurrency gate of any kind. Phase 1 closes this by replacing both with
a persistent, resizable worker pool. This release lands the pool itself
and its substrate, and migrates both existing gate-resize entry points
(`resize_transfer_semaphore()`, `resize_large_payload_semaphore()`) onto
it without changing their external contract — so `throttle_monitor.py`'s
tick loop (Section 1G, a later session) needs no changes yet either.

## Sections landed

### 1A — `sync_engine/thread_registry.py` (new file)

Pure worker-handle bookkeeping substrate — nothing else in Phase 1 has
been wired to it yet in this file's own session, per the guide's scoping.
Lock-protected `ThreadRegistry` class: `register()` / `unregister()` /
`list_active()` / `count_active()`, storing thread object, pool name,
start time (`time.monotonic()`), and status (`running`/`done`/`failed`)
per handle. A shared, process-wide `REGISTRY` instance is exported for
real callers; the class itself is separately instantiable so tests (and
future pools) can exercise a registry in full isolation.

### 1B — `sync_engine/worker_pool.py` (new file)

`ElasticWorkerPool` — the persistent, resizable pool itself, built on
1A's registry. Fixed-shape API, frozen for the rest of Phase 1:
`submit(fn, *args, **kwargs)`, `resize(new_limit)`, `current_limit`,
`active_count`. Internally: N long-lived worker threads pulling from an
internal queue (not a fresh executor per call), each registered with
`thread_registry.py`. Grow is immediate (spawn + release); shrink absorbs
in the background via a daemon thread (acquire the excess permits, then
queue one shutdown sentinel per excess worker) — the same non-blocking-
caller shape `state.resize_transfer_semaphore()` already used, generalized
into this class. Never resizes below 1.

Also exposes a `threading.Semaphore`-compatible surface —
`acquire()`/`release()`/`with pool:`, and a read-only `_value` forwarding
property — kept **only** so Sections 1C/1D below can rewire
`TRANSFER_SEMAPHORE`/`LARGE_PAYLOAD_SEMAPHORE` without also having to
rewrite `sync_ops.py` in this same release. See the module's own
docstring ("Two independent gating surfaces") for the full reasoning, and
Section 1E (not yet done) for who removes it.

### 1C — `sync_engine/state.py`: `TRANSFER_SEMAPHORE` on `ElasticWorkerPool`

`TRANSFER_SEMAPHORE` is now an `ElasticWorkerPool("TRANSFER_SEMAPHORE",
DYNAMIC_MAX_LANES)` instance instead of a bare `threading.Semaphore`.
`resize_transfer_semaphore(new_limit)` keeps its exact external name,
signature, and return-value contract (still returns the new lane count,
still floors at 1) — only its internals changed, now delegating to
`TRANSFER_SEMAPHORE.resize()`. `sync_ops.py`'s `with transfer_pool:` call
site (line 246) is untouched and keeps working unmodified against the new
object, because `ElasticWorkerPool` implements the same context-manager
surface. `state._current_lanes` is kept as a plain module-level int,
updated in lockstep, since existing test code reads it directly.

### 1D — `sync_engine/state.py`: `LARGE_PAYLOAD_SEMAPHORE` on `ElasticWorkerPool`

Identical treatment to 1C, applied to `LARGE_PAYLOAD_SEMAPHORE` /
`resize_large_payload_semaphore()` — done as its own commit rather than
folded into 1C, since it's a second, independently-locked pool (its own
`_large_lane_lock`, its own `ElasticWorkerPool` instance, its own
background-shrink thread) and mixing both swaps risks conflating the two
pools' bugs. Starts at 1 permit/worker, per the existing "never start
optimistic" rule already documented in `state.py`'s 5C‑i block.
`state._current_large_lanes` kept as a plain int for the same reason as
1C.

## What does NOT change in this release

Per the guide's own "What Does Not Change Across Any Of These Sessions"
(§4) plus this release's own scope:

- `sync_ops.py` and `apply_ops.py` — byte-for-byte unchanged. Both still
  dispatch exactly as `MultiGate_Status_and_Roadmap.docx` §1.2 describes.
  Both `TRANSFER_SEMAPHORE.submit()` and `LARGE_PAYLOAD_SEMAPHORE.submit()`
  exist and are fully functional as of this release, but nothing calls
  them yet — their persistent workers sit idle. This is expected and is
  exactly the "interface frozen, next session wires the caller" handoff
  the guide's session split is built around.
- `throttle_monitor.py` — unchanged. Its two existing tick-end resize
  calls (`resize_transfer_semaphore(get_gate4_limit())`,
  `resize_large_payload_semaphore(large_target)`) work unmodified against
  the new internals, since both functions kept their exact contract.
- The three real AIMD gates, `calibration.py`, `gate.py`'s
  `GateSpec`/`GATE_TABLE`, and fleet lease/cooldown/heartbeat logic — all
  untouched, same as every prior release in this series.

## New files

- `sync_engine/thread_registry.py`
- `sync_engine/worker_pool.py`
- `tests/test_thread_registry.py` (Section 1A acceptance test — 13/13)
- `tests/test_worker_pool.py` (Section 1B acceptance test — 10/10)

## Modified files

- `sync_engine/state.py` — `TRANSFER_SEMAPHORE` / `LARGE_PAYLOAD_SEMAPHORE`
  internals only (Sections 1C, 1D). No other function in this file was
  touched.

## Tests

New, this release:

```
tests/test_thread_registry.py ............................ 13/13
tests/test_worker_pool.py .................................. 10/10
```

- `test_thread_registry.py` covers register/unregister/list-active/
  count-active, status transitions, and — per the guide's explicit
  Acceptance Check wording — concurrent access from real `threading.Thread`
  objects (not mocks): a 50-thread concurrent-register burst with no lost
  or duplicate handle IDs, interleaved concurrent register/unregister, and
  a torn-record check while readers and writers run simultaneously.
- `test_worker_pool.py` covers the guide's three explicit Acceptance
  Check items for 1B: submitting N units of work at `limit=k` never
  observes concurrency above k; `resize()` up and down mid-flight (grow
  measurably raises observed concurrency, shrink measurably lowers it,
  with no deadlock and no permit leak); and `resize(1)` fully serializes
  submitted work without ever blocking permanently. Also covers the
  legacy `acquire()`/`release()`/`with pool:` compatibility surface 1C/1D
  depend on, and the `initial_limit`/`resize()` floor-at-1 rule.

Full existing regression suite re-run after this change:

```
tests/test_apply_ops_section6c.py .......................... 6/6
tests/test_calibration_section5a.py ....................... 12/12
tests/test_calibration_section5c_ii.py .................... 10/10
tests/test_concurrency_fix.py .............................. PASS
tests/test_fleet_section3.py ............................... 15/15
tests/test_gate_section2.py .................................. 9/9
tests/test_gate_section6a.py .................................. 5/5
tests/test_pool_split_section5c_i.py ....................... 18/18  (UNMODIFIED — Section 1C's own Acceptance Check)
tests/test_surgery.py ....................................... PASS
tests/test_throttle_monitor_section4b.py ..................... 8/8
tests/test_throttle_monitor_section6b.py ..................... 5/5
tests/test_throttle_monitor_section7a.py ..................... 6/6
tests/test_throttle_monitor_section7b.py .................... 11/11
tests/test_throttle_monitor_section7c.py ..................... 8/8
tests/test_units_section5b_ii.py ............................. 4/4
```

**Zero regressions.** One fix was required to reach that: `state.
TRANSFER_SEMAPHORE._value` / `state.LARGE_PAYLOAD_SEMAPHORE._value` —
`threading.Semaphore`'s own private permit counter, read directly by
`tests/test_throttle_monitor_section6b.py::test_probe_does_not_touch_
transfer_semaphore` (a pre-Phase-1 test, out of this session's scope to
rewrite) — no longer exists once both objects became `ElasticWorkerPool`
instances. Added a read-only `_value` forwarding property to
`ElasticWorkerPool` (delegates to the internal legacy gate's own
`_value`) rather than edit the test, since the test's intent — "the
keepalive probe must not silently consume a permit" — is still exactly
what it should be checking, and the internal-attribute forwarding is a
one-line, clearly-commented compatibility shim, not a behavior change.

`tests/test_apply_ops_section6c.py::test_reference_hardware_regression_
end_to_end` failed once (5/6) on one of several full-suite runs, passed
3/4 times when rerun in isolation immediately after — this is the same
pre-existing, real-wall-clock timing flakiness already called out in
`CHANGES_v25.7F.md`'s own Validation section (unrelated to anything this
release touches; it never imports `state.py`'s semaphore/pool machinery).
Not a regression introduced by 1A–1D.

## Sequencing / what's next

Per `MPSAS_Phase1_Developer_Guide.docx` §3, 1C and 1D could be done in
either order relative to each other (both depend only on 1B) but both had
to land before 1E — done. Next action, per the guide's own closing line:

**Begin Section 1E — outbound dispatch cutover (`sync_ops.py`).**

Do not begin 1E by touching `apply_ops.py` in the same session — 1E
proves the `ElasticWorkerPool.submit()` pattern once on the side that
already has a gate (outbound), before 1F reuses it on the side that has
none (inbound), exactly as the guide requires.
