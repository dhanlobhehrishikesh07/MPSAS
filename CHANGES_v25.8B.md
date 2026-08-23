# MPSAS v25.8B — MultiGate Phase 1, Section 1E (Outbound Dispatch Cutover)

Companion: `MPSAS_Phase1_Developer_Guide.docx`, Section 1E. Reference
`MultiGate_Status_and_Roadmap.docx`, Phase 1, Step 2.

This release is the fifth of Phase 1's eight sessions, and the first one
that changes real dispatch behavior — everything in v25.8A (Sections
1A–1D) built and wired the `ElasticWorkerPool` substrate but deliberately
left `sync_ops.py` and `apply_ops.py` untouched. This release cuts
`sync_ops.py`'s outbound chunk dispatch over to that substrate.
`apply_ops.py` remains completely untouched — inbound is still the only
fully-ungated dispatch path in MPSAS; that is Section 1F, its own
dedicated future session per the guide's session-sized work breakdown.

## Issue addressed

`MultiGate_Status_and_Roadmap.docx` §1.2: outbound dispatch's concurrency
gate was "checked too late" — `sync_ops.py:246`'s `with transfer_pool:`
only wrapped a **fresh** `ThreadPoolExecutor(max_workers=5)` (5 new OS
threads) constructed inline for every single file upload. The semaphore
bounded how many files could be *inside* that block at once, but each
file that got in still spawned its own private set of 5 raw OS threads —
concurrency was bounded per-file, not globally, and every file paid full
thread-spawn cost regardless of how busy the system already was.

## Section landed

### 1E — `sync_engine/sync_ops.py`: outbound dispatch cutover

In `_upload_file_chunks()`, replaced `with transfer_pool:` + the inline
`ThreadPoolExecutor(max_workers=5)` block with per-chunk calls into
`transfer_pool.submit()`, where `transfer_pool` is still selected by the
same `is_huge_payload(total_chunks)` router 5C‑i introduced (`TRANSFER_
SEMAPHORE` for ordinary files, `LARGE_PAYLOAD_SEMAPHORE` for huge-payload
files) — the router itself is untouched by this section.

Because `ElasticWorkerPool.submit()` is fire-and-forget by design (see
`worker_pool.py`'s own docstring: "never blocks the caller" — there is no
`Future` to wait on), chunk completion is now signalled back to the
calling thread over a plain `queue.Queue` instead of
`as_completed(futures)`: one `_dispatch_chunk(idx)` wrapper per chunk
puts `upload_worker(idx)`'s `(idx, result)` return value onto a local
`chunk_done` queue when it finishes; the calling thread (itself already a
per-file background thread — see `sync_create_file`, unchanged) blocks on
`chunk_done.get()` exactly `total_chunks` times before proceeding. Net
effect for every caller of `_upload_file_chunks()` is identical to
before: the function does not proceed past the chunk pass until every
chunk has been attempted exactly once, and `chunk_payload[str(idx)]` is
assembled correctly regardless of which order chunks actually finish in.

Concurrency is now bounded by `transfer_pool.current_limit` — a single,
shared, live-resizable number (resized every 5s by
`throttle_monitor.py`'s tick, unchanged in this release) — across
**every** file currently uploading through that pool, not by a fixed
`max_workers=5` re-created fresh per file. A burst of many simultaneous
file uploads now competes for the same bounded set of persistent workers
instead of each spawning its own private 5.

**Per the guide's explicit scope, nothing about per-chunk logic changed:**
`upload_worker()` itself — the retry-with-backoff chunk read
(`_read_chunk_with_backoff`), the disk_io/bandwidth `report_chunk_result`
split, the Drive upload call, and its `(idx, result)` return shape — is
byte-for-byte unchanged. The 50%-failure abort threshold, the final
checksum computation, and the atomic inventory+journal+transfer push to
Firebase are all unchanged and still run exactly once per file, after the
chunk pass completes.

**Also explicitly unchanged, per Section 1E's own scope (and confirmed
by re-running the tests that cover them):** the `is_huge_payload()`
router itself; `state.py`'s `TRANSFER_SEMAPHORE` / `LARGE_PAYLOAD_
SEMAPHORE` / `resize_transfer_semaphore()` / `resize_large_payload_
semaphore()`; `throttle_monitor.py`'s tick-end resize calls;
`sync_create_file()`'s own outer `threading.Thread(target=
_upload_file_chunks, ...)` per-file spawn (`sync_ops.py:85`) — that
thread now does lightweight orchestration only (dispatch + wait), since
the 5-raw-threads-per-file cost that used to live directly under it is
gone; `apply_ops.py` in its entirety.

## What does NOT change in this release

- `apply_ops.py` — byte-for-byte unchanged. Inbound dispatch is still a
  fully-unbounded `threading.Thread` per file with zero concurrency gate,
  exactly as `MultiGate_Status_and_Roadmap.docx` §1.2 describes. Section
  1F, next.
- `throttle_monitor.py` — unchanged. Its two existing tick-end resize
  calls still work unmodified.
- `state.py` — unchanged in this release (Sections 1C/1D already landed
  in v25.8A).
- The `sync_engine.worker_pool.ElasticWorkerPool` / `sync_engine.
  thread_registry.ThreadRegistry` public API — unchanged; this release is
  purely a new caller of the fixed-shape `submit()` method 1B froze.
- The three real AIMD gates, `calibration.py`, `gate.py`'s `GateSpec`/
  `GATE_TABLE`, and fleet lease/cooldown/heartbeat logic — all untouched,
  same as every prior release in this series.

## Modified files

- `sync_engine/sync_ops.py` — `_upload_file_chunks()` dispatch block only
  (the `with transfer_pool:` / `ThreadPoolExecutor` replacement described
  above). No other function in this file was touched. Import list updated:
  `concurrent.futures.ThreadPoolExecutor` / `as_completed` removed (no
  longer used anywhere in the file); `queue` added.

## New files

- `tests/test_sync_ops_section1e.py` — Section 1E acceptance tests (see
  below).

## Tests

New, this release — `tests/test_sync_ops_section1e.py`:

```
tests/test_sync_ops_section1e.py .......................... 6/6
```

Drives the real `sync_ops._upload_file_chunks()` end to end with
`get_drive_service` / `drive_upload_chunk` / `_fb_ref` / `get_local_
inventory` / `save_local_inventory` monkeypatched at the `sync_ops`
module level (same convention `tests/test_apply_ops_section6c.py` uses
for `apply_ops`), and real `Gate` objects installed into `state.
LOCAL_GATES` so `report_chunk_result()` records into something inspectable
(same convention as that file's own `_fresh_gates()`):

- `test_dispatch_uses_pool_submit_not_threadpoolexecutor` — confirms
  `sync_ops` no longer imports `ThreadPoolExecutor`/`as_completed` at all,
  and that a spy pool substituted for `TRANSFER_SEMAPHORE` receives
  exactly one `submit()` call per chunk.
- `test_concurrency_bounded_by_pool_current_limit` — the actual fix,
  proven directly: a real, isolated `ElasticWorkerPool` resized to
  `limit=3` never observes more than 3 concurrent chunk uploads for a
  12-chunk file, with a sanity check that concurrency was genuinely
  exercised (`max > 1`) so the assertion isn't vacuous.
- `test_one_disk_io_and_one_bandwidth_sample_per_chunk` — the guide's own
  explicit Acceptance Check wording for this section, reproduced as an
  assertion: exactly one `disk_io` and one `bandwidth` sample recorded
  per chunk, and exactly one atomic bundle pushed for a fully-successful
  upload.
- `test_chunk_payload_assembly_is_order_independent` — forces chunk
  completion order to be the exact reverse of submission order and
  confirms every chunk still lands at its correct index in the pushed
  `chunks` dict — the guarantee `as_completed(futures)` gave before, now
  reconstructed from a plain completion queue.
- `test_fifty_percent_failure_threshold_still_aborts` — 5 of 8 chunks
  fail permanently; confirms the upload aborts and pushes nothing to
  Firebase, unchanged from before this section.
- `test_router_still_selects_large_payload_pool_for_huge_files` — a
  huge-payload file (`total_chunks >= HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD`)
  still routes every chunk's `submit()` call through
  `LARGE_PAYLOAD_SEMAPHORE`, not `TRANSFER_SEMAPHORE`.

Section 1E's own Acceptance Check, re-run unmodified:

```
tests/test_concurrency_fix.py ............................... PASS
tests/test_pool_split_section5c_i.py ....................... 18/18
```

Full existing regression suite re-run after this change:

```
tests/test_apply_ops_section6c.py .......................... 5-6/6  (see note below)
tests/test_calibration_section5a.py ....................... 12/12
tests/test_calibration_section5c_ii.py .................... 10/10
tests/test_concurrency_fix.py ............................... PASS
tests/test_fleet_section3.py ............................... 15/15
tests/test_gate_section2.py .................................. 9/9
tests/test_gate_section6a.py .................................. 5/5
tests/test_pool_split_section5c_i.py ....................... 18/18
tests/test_surgery.py ....................................... PASS
tests/test_sync_ops_section1e.py .............................. 6/6  (new, this release)
tests/test_thread_registry.py .............................. 13/13
tests/test_throttle_monitor_section4b.py ..................... 8/8
tests/test_throttle_monitor_section6b.py ..................... 5/5
tests/test_throttle_monitor_section7a.py ..................... 6/6
tests/test_throttle_monitor_section7b.py .................... 11/11
tests/test_throttle_monitor_section7c.py ..................... 8/8
tests/test_units_section5b_ii.py ............................. 4/4
tests/test_worker_pool.py .................................... 10/10
```

**Zero regressions.** `tests/test_apply_ops_section6c.py::test_reference_
hardware_regression_end_to_end` failed once (5/6) on one of several
full-suite runs in this session, and passed on immediate reruns in
isolation (2/3) — this is the exact same pre-existing, real-wall-clock
timing flakiness already called out in `CHANGES_v25.7F.md`'s Validation
section and again in `CHANGES_v25.8A.md`'s. Confirmed unrelated to this
release: `apply_ops.py` is not touched by Section 1E at all, and this
test does not import `sync_ops.py` or `worker_pool.py`.

## Sequencing / what's next

Per `MPSAS_Phase1_Developer_Guide.docx` §3, 1E depended on 1C and 1D
(both landed in v25.8A) — done. Next action, per the guide's own closing
line for this section:

**Begin Section 1F — inbound `download_pool` cutover (`apply_ops.py`).**

Per the guide: "Largest and highest-risk single file in Phase 1 (803
lines); treat as its own dedicated session and do not combine with 1E or
1G." 1E deliberately did not touch `apply_ops.py`, even though it has the
more urgent bug (inbound has zero gate at all, vs. outbound's now-bounded
pool) — 1E's job was to prove the `ElasticWorkerPool.submit()` pattern
once on the side that already had a gate, before 1F reuses the identical
pattern on the side that has none.
