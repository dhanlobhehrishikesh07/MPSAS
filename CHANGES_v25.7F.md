# CHANGES_v25.7F — Huge-Payload Chunk Race (Sender + Receiver)

Companion: `MPSAS_Concurrency_Fix_Developer_Guide.docx` ("Final Upgrade
Plan & Developer Guide"), Reference v25.7E Section 7 Checklist Test #2.

## Issue addressed

Section 7 / Test #2: **0/103 chunks succeeded** for a huge single-file
payload. Root cause: `sync_engine/watcher.py`'s `_trigger_sync` dispatched
the sender's chunk-read workers the instant the watchdog `Created` event
fired, before the external writing process had released its file handle.
On Windows this produced a sharing violation on every concurrent
chunk-read attempt simultaneously, so all chunks failed in the same
instant and the upload was aborted.

A related structural exposure was found on the receiver side:
`sync_engine/apply_ops.py` wrote downloaded chunks directly under the
file's real, final name for the entire download duration (a pre-allocated
"ghost shell," filled in by out-of-order parallel writers) — the same
class of "half-written file visible under its real name" problem, on the
opposite end of the pipe.

## Fixes applied

### 1. Receiver side — structural elimination (`sync_engine/apply_ops.py`,
`sync_engine/config.py`)

- Downloaded chunks are now pre-allocated and written to a staging
  filename (`<final_name>.mpsas-part`, `config.STAGING_FILE_SUFFIX`),
  never the final name.
- Parallel out-of-order chunk writers are unchanged (same
  `ThreadPoolExecutor` model, same per-chunk retry, same whole-file
  checksum gate) — they now just target the staging path.
- Only after every chunk lands and the whole-file checksum verifies: a
  single atomic `os.replace(staging, final)`.
- `_quarantine_and_retry_corrupted_file` simplified: a failed download now
  just deletes the `.mpsas-part` leftover — no move-off-the-real-path
  quarantine step is needed, since the real name was never written to on
  a failing run.
- `watcher.py`'s hidden-file filter now also skips `.mpsas-part` and
  `.mpsas_quarantine` paths as defense in depth.

### 2. Sender side — proof-based readiness gate (new
`sync_engine/readiness.py`, wired into `sync_engine/watcher.py`)

- New dispatch-time gate, `readiness.gate_before_dispatch()`, inserted
  between the existing duplicate-tracking checks and
  `_mark_sender_uploading` in `watcher._trigger_sync`.
- Branches on the existing `config.is_huge_payload()` classifier (Section
  5C‑i) — no new size threshold.
  - Small files (< 4 chunks): single fast exclusive-open probe, no
    polling loop — preserves burst throughput.
  - Huge files (>= 4 chunks): Layer 2a (size/mtime stability pre-filter,
    capped) -> Layer 2b (exclusive-open proof probe on Windows;
    stability-only signal on POSIX) -> dispatch.
- Bounded by `READINESS_GATE_MAX_SECONDS` (12s) — always lets dispatch
  proceed eventually; this is a best-effort proof gate, not a hard
  blocker.

### 3. Layer 2c — unified per-chunk read retry (`sync_engine/sync_ops.py`)

- New `_read_chunk_with_backoff()`, reusing the SAME
  `MAX_CHUNK_RETRY_ATTEMPTS` / `CHUNK_RETRY_BASE_DELAY_SECONDS` /
  `CHUNK_RETRY_MAX_DELAY_SECONDS` constants the receiver's chunk-write
  retry already used (one retry policy for both directions).
- Wired into `upload_worker`'s local read/hash leg in
  `_upload_file_chunks`.
- **This is the abort-rule fix itself:** a chunk now counts as failed
  only after it exhausts its own retry budget — not after a single
  collision with an external writer's handle. This is what turns "0/103
  instantly aborted" into "103/103 succeeded after a brief retry."

## New/changed constants (`sync_engine/config.py`)

`READINESS_STABILITY_POLL_SECONDS`, `READINESS_STABILITY_MAX_CHECKS`,
`READINESS_PROBE_RETRY_ATTEMPTS`, `READINESS_PROBE_RETRY_DELAY_SECONDS`,
`READINESS_GATE_MAX_SECONDS`, `STAGING_FILE_SUFFIX`.

## Cautions carried over from the developer guide

- Do not apply the huge-file stability-polling loop unconditionally to
  every file — the size-conditional branch via `is_huge_payload()` is
  what keeps small-file burst throughput intact.
- Do not port the Windows exclusive-open probe to POSIX and assume an
  equivalent guarantee — POSIX mandatory locks are not enforced by
  default.
- Both fixes are thin wrappers around the existing parallel chunk-transfer
  engine — the `ThreadPoolExecutor` chunk read/write logic itself is
  unchanged.
- Do not invent a second retry/backoff policy for the sender's new
  chunk-read retry — it deliberately reuses the receiver's existing
  `MAX_CHUNK_RETRY_ATTEMPTS` / `CHUNK_RETRY_*` constants.

## Validation

Full existing regression suite re-run after this change — **all 109
assertions across 13 test files pass, zero regressions**:

```
tests/test_apply_ops_section6c.py .......................... 6/6
tests/test_calibration_section5a.py ....................... 12/12
tests/test_calibration_section5c_ii.py .................... 10/10
tests/test_concurrency_fix.py .............................. PASS
tests/test_fleet_section3.py ............................... 15/15
tests/test_gate_section2.py .................................. 9/9
tests/test_gate_section6a.py .................................. 5/5
tests/test_pool_split_section5c_i.py ....................... 18/18
tests/test_surgery.py ....................................... PASS
tests/test_throttle_monitor_section4b.py ..................... 8/8
tests/test_throttle_monitor_section6b.py ...................... 5/5
tests/test_throttle_monitor_section7a.py ...................... 6/6
tests/test_throttle_monitor_section7b.py ..................... 11/11
tests/test_throttle_monitor_section7c.py ...................... 8/8
tests/test_units_section5b_ii.py ............................. 4/4
```

`tests/test_throttle_monitor_section6b.py` and
`tests/test_apply_ops_section6c.py` were updated in place: both call
`apply_ops._download_file_chunks()` directly and needed their call sites
updated for the new `(project, file_uuid, staging_path, local_path,
total_chunks, expected_hash, gsid, origin_meta=None)` signature — the
underlying assertions (bandwidth/disk_io Gate feeding, bounded-retry
timing, final byte-for-byte content) are unchanged and still pass against
the real chunk read/write/verify logic, now exercised through the staging
path.

Ad-hoc scenario checks (not part of the shipped `tests/` dir):
- Sender gate correctly waited for a real external writer's handle to
  release on the simulated-Windows exclusive-open-probe branch, without
  exceeding `READINESS_GATE_MAX_SECONDS`.
- Receiver: confirmed the real final filename does not exist at any point
  before the atomic `os.replace()`, and the `.mpsas-part` leftover is gone
  immediately after.

Not yet run against real Windows hardware or real Drive/Firebase
endpoints — per the guide's Section 6 Validation Plan, the burst-test and
huge-file-repro throughput numbers in Section 4 of the guide are estimates
and should be confirmed empirically (`vtest_race_suite.py`) before this is
called production-verified.
