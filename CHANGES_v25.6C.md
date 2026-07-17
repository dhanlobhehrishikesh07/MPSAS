# MPSAS v25.6C — Bounded Retry / Circuit Breaker for Download Workers (root-cause remediation, part 3 of 3 of Section 6)

Companion: `MPSAS_Section6_Split_Developer_Guide.docx`, Section 6C.

**Section 6 is now complete: 6A ✅, 6B ✅, 6C ✅.** This is the third and
final independent sub-section required before the 5C‑i Closure Checklist
can be re-run. Independent of 6A/6B — no shared code, ships in any order
relative to them. **5C is still NOT closed by this release** — per the
guide's dependency note, do not begin 5D until real-hardware
re-verification (below) actually passes.

## The bug

`apply_ops.py`'s `download_worker` (chunk write leg, around the
`open(local_path, "r+b")` call) had no bound on retry attempts and no
check for whether the local target's parent directory still existed
before each attempt. On the reference-hardware run, deleting the
destination folder mid-transfer put one chunk (`burst_000070.bin`) into
a retry loop that ran for **7+ minutes straight** — every 1-2 seconds,
indefinitely, with no backoff and no exit condition — consuming a worker
slot and repeatedly reporting `ok=False` into the `disk_io` Gate's
window the entire time it ran, which independently degraded that Gate's
own measurements during the concurrent large-payload test.

The outer `_download_file_chunks` scan loop compounded this: a chunk
that never gets added to `processed_indices` stays `status: READY` in
the transfer entry's chunk map forever, so every `poll_interval` pass
(0.2-0.5s) simply re-dispatched the same permanently-unwritable chunk
again — bounding retries *within* one `download_worker` call is
necessary but not sufficient on its own to satisfy the section's actual
goal ("fail fast and once, **never retry indefinitely**").

## The fix

- **`sync_engine/config.py`** — new Section 6C constants, immediately
  after 6A/6B's `EWMA_ALPHA_P95`:
  - `MAX_CHUNK_RETRY_ATTEMPTS = 5` — hard ceiling on write attempts for
    one chunk.
  - `CHUNK_RETRY_BASE_DELAY_SECONDS = 0.5` /
    `CHUNK_RETRY_MAX_DELAY_SECONDS = 8.0` — standard doubling-with-cap
    backoff, `delay = min(cap, base * 2**(attempt-1))` — same shape as
    TCP retransmission timers and AWS SDK defaults.

- **`sync_engine/apply_ops.py`**
  - New module-level helper `_write_chunk_with_backoff(local_path,
    chunk_bytes, chunk_index, file_uuid)` — the standard circuit-breaker
    pattern (Hystrix / resilience4j / AWS SDK retry policies): a
    bounded, provably-terminating retry schedule instead of an
    open-ended loop.
    - **Fast-path exit**: checks `os.path.isdir(parent_dir)` before each
      attempt — a confirmed-permanent condition ("the destination is
      gone") now exits on a single check instead of being rediscovered
      by catching the same `FileNotFoundError` over and over. This is
      what collapses the 7-minute loop down to a single log line.
    - **Bounded attempts**: the `for attempt in range(1,
      MAX_CHUNK_RETRY_ATTEMPTS + 1)` loop has a fixed, finite upper
      bound — cannot retry forever by construction.
    - **Bounded backoff**: exponential delay between attempts, capped.
    - **Single failure report**: `report_chunk_result("disk_io", False,
      0.0)` is called exactly once per abandoned chunk (on the fast-path
      exit, and again as a separate terminal case when
      `MAX_CHUNK_RETRY_ATTEMPTS` is exhausted via repeated transient
      `FileNotFoundError`s), never once per attempt — this is what stops
      a retry storm from polluting the very Gate window it's supposed to
      be protecting.
    - A non-`FileNotFoundError` local write failure (permissions, disk
      full, etc.) is still reported exactly once and treated as
      terminal, rather than falling through to an unbounded retry of an
      error class the guide never analyzed.
  - `download_worker`'s chunk-write leg now calls
    `_write_chunk_with_backoff(...)` instead of a bare `try`/`except`
    around a single `open()`/`write()`.
  - `_download_file_chunks` gains an `abandoned_indices` set (parallel
    to the existing `processed_indices`, same lifetime/scope, guarded by
    a small local lock since multiple `download_worker` threads can
    abandon different chunks concurrently). The scan loop now skips any
    `idx` already in `abandoned_indices` in addition to
    `processed_indices` — this is the piece that makes "once" actually
    mean once at the file level, not just within a single
    `download_worker` call: without it, the outer loop would still
    re-dispatch a permanently-abandoned chunk on every `poll_interval`
    pass for the rest of the file's `MAX_DOWNLOAD_WAIT` (20-minute)
    budget.

### CAUTION — what this does NOT change

Per the guide's own caution box: this does not change what counts as a
*permanent* local-file error, only how it's handled. A transient
`FileNotFoundError` (e.g. a brief race with folder creation) still gets
its full `MAX_CHUNK_RETRY_ATTEMPTS` budget — the `isdir()` fast-path only
short-circuits when the parent directory itself is confirmed gone, not
on the first raw `FileNotFoundError`. A legitimately transient race
still deserves its retries — verified by
`test_transient_race_still_recovers` below.

## Tests

`tests/test_apply_ops_section6c.py` — 6/6 passing. Tests 1-5 drive
`_write_chunk_with_backoff` directly (`time.sleep` monkeypatched to a
recording no-op so the suite runs in milliseconds); test 6 drives the
real `_download_file_chunks` pipeline end to end on a daemon thread,
polling for abandonment rather than waiting on the function's own
20-minute file-level timeout, and does **not** mock `time.sleep` — it
asserts on real wall-clock elapsed time.

1. Bounded retry count — a chunk whose target never appears makes
   exactly `MAX_CHUNK_RETRY_ATTEMPTS` attempts, then stops
2. Fast-path on missing parent directory — deleting it before the first
   attempt yields exactly 1 attempt, zero sleeps, immediate abandon
3. Exponential backoff shape — recorded delays match
   `base * 2**(n-1)` capped at `CHUNK_RETRY_MAX_DELAY_SECONDS`, in order
4. Single failure report per chunk — exactly one `disk_io` report filed
   regardless of attempt count
5. Transient race still recovers — a target that appears on attempt 2
   of 5 succeeds normally, exactly one `True` report filed
6. Reference-hardware regression, end to end — re-running the exact
   delete-mid-transfer scenario that produced 7+ minutes of retries on
   `burst_000070.bin` now shows the chunk abandoned within seconds, with
   exactly 1 `disk_io` failure sample filed, not dozens

No regressions: the full existing suite (`test_gate_section2.py` 9/9,
`test_units_section5b_ii.py` 16/16, `test_gate_section6a.py` 5/5,
`test_throttle_monitor_section6b.py` 5/5, `test_pool_split_section5c_i.py`
18/18, `test_calibration_section5a.py` 12/12,
`test_calibration_section5c_ii.py` 10/10, `test_fleet_section3.py` 15/15,
`test_throttle_monitor_section4b.py` 8/8) still passes unchanged.

## Real-hardware re-verification (non-negotiable, per guide §3) — NOT run yet

This release is not complete on in-process test suites alone. Before
re-running the original 5C‑i Closure Checklist for sign-off:

1. Re-run the 5C‑i Closure Checklist's test #1 (small-file baseline)
   untouched — confirm gate4 climbs past 1 within the AIMD window's
   normal cadence, not stuck at tick 1's value.
2. Grep the fresh log to confirm the bandwidth Gate's `samples_seen`
   tracks with real chunk volume, not stuck in single digits over a
   multi-minute run.
3. Re-run the mixed scenario (small burst + concurrent large payload)
   and confirm no chunk produces more than `MAX_CHUNK_RETRY_ATTEMPTS` log
   lines even if a destination is deliberately deleted mid-run — this is
   now an expected, bounded, recoverable event, not a test hazard to
   avoid.
4. Only then re-run the original 5C‑i Closure Checklist end-to-end for
   the 9,000-11,000 files/hour sign-off.

Do not begin 5D until all four of the above pass on real reference
hardware, untouched mid-run.
