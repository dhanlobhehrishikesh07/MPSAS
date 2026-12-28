> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS**

**Concurrency Fix — Final Upgrade Plan & Developer Guide**

*Huge-Payload Chunk-Read/Write Race — Sender & Receiver Path*

Reference: v25.7E — Section 7 Checklist, Test \#2 \| Status: Approved
for implementation

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>DOCUMENT SCOPE</strong></p>
<p>• Covers the finalized fix for the huge single-payload chunk failure
(0/103 chunks, Test #2, Section 7) discovered on the sender-side
watcher.</p>
<p>• Covers the related structural exposure identified on the
receiver-side download/reassembly path during the same review.</p>
<p>• This is an architectural fix, not a patch — it changes how
readiness is determined, not the existing parallel chunk transfer
engine.</p></td>
</tr>
</tbody>
</table>

1\. Problem Statement

Section 7 / Test \#2 reported: 0/103 chunks succeeded for a huge
single-file payload. Root-cause analysis (line-by-line, not
log-inference) traced this to sync_engine/watcher.py and
sync_engine/sync_ops.py: the sender's chunk-read workers open the source
file for reading the instant the watchdog Created event fires — before
the external writing process has released its file handle. On Windows
this produces a sharing violation on every concurrent chunk-read attempt
simultaneously, so all chunks fail in the same instant and the upload is
aborted.

This was confirmed distinct from Issue 3 (detection loss —
duplicate/missing-awareness dispatch) and Issue 5 (folder-ready stall —
parent-folder dependency ordering). This is a pure read-timing race
against a file that is known to exist but is not yet stable.

During review, a structurally related exposure was identified on the
receiver side: sync_engine/apply_ops.py writes downloaded chunks
directly under the file's real, final name for the entire download
duration (a “ghost shell” pre-allocated at full size, filled in by
out-of-order parallel writers). This is the same class of “half-written
file visible under its real name” problem, on the opposite end of the
pipe.

2\. Final Architectural Decision

2.1 Receiver Side — Structural Elimination

MPSAS fully controls the receiver's write path, so this side gets a
guarantee, not a mitigation:

- Pre-allocate and write all downloaded chunks to a staging filename
  (e.g. file.ext.mpsas-part), never the final name.

- Parallel, out-of-order chunk writers (ThreadPoolExecutor) are
  unchanged — same seek/write-per-chunk model, same per-chunk retry,
  same whole-file checksum gate.

- Only after every chunk lands and the whole-file checksum verifies: a
  single atomic os.replace(staging, final).

- Corruption handling simplifies — a failed download simply deletes the
  .mpsas-part leftover; no move-off-the-real-path quarantine step is
  needed.

2.2 Sender Side — Proof-Based Readiness Gate

MPSAS does not control the external writer, so this side gets a layered,
proof-first gate inserted between duplicate-detection and dispatch:

- Branch on the existing config.is_huge_payload(total_chunks) classifier
  — the same one already used to route TRANSFER_SEMAPHORE vs
  LARGE_PAYLOAD_SEMAPHORE and to switch the throttle baseline between
  files/sec and MB/s.

  - Small files (\< 4 chunks): single fast exclusive-open probe, no
    polling loop. Dispatch immediately — preserves burst throughput.

  - Huge files (≥ 4 chunks): full gate — Layer 2a (size/mtime stability
    pre-filter, capped) → Layer 2b (exclusive-open proof probe on
    Windows; stability-only signal on POSIX, where mandatory locks
    aren't guaranteed) → dispatch.

- Layer 2c, applied everywhere: per-chunk read retry with backoff on
  failure, reusing the existing MAX_CHUNK_RETRY_ATTEMPTS /
  CHUNK_RETRY_BASE_DELAY_SECONDS / CHUNK_RETRY_MAX_DELAY_SECONDS
  constants already defined in config.py for the receiver's chunk-write
  retries — one retry policy for both directions, not two.

- Abort-rule fix: a chunk counts as failed only after it exhausts its
  own retries — not after a single collision. This alone is what turns
  “0/103 instantly aborted” into “103/103 succeeded after a brief
  retry.”

3\. Implementation Map

Concrete touch points, for the developer picking this up:

| **File / Function**                                              | **Change**                                                                                                                                                                 |
|------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| sync_engine/watcher.py → \_trigger_sync                          | Insert readiness-gate call before \_mark_sender_uploading, after existing duplicate-tracking checks.                                                                       |
| sync_engine/config.py                                            | No new threshold — reuse HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD / is_huge_payload(). Add gate-specific timeout/backoff constants alongside existing CHUNK_RETRY\_\* constants. |
| sync_engine/sync_ops.py → upload_worker                          | Wrap open(local_path, "rb") in retry/backoff (Layer 2c). Fix abort threshold in \_upload_file_chunks to be per-chunk-retry-aware, not first-pass-count-based.              |
| sync_engine/apply_ops.py → \_apply_create_file_body              | Change ghost-shell target from local_path to a staging path (local_path + ".mpsas-part").                                                                                  |
| sync_engine/apply_ops.py → \_download_file_chunks                | Unchanged internally — receives staging_path instead of local_path. Add os.replace(staging_path, local_path) after whole-file checksum passes.                             |
| sync_engine/apply_ops.py → \_quarantine_and_retry_corrupted_file | Simplify: delete/replace staging leftover instead of shutil.move off the real path.                                                                                        |

4\. Throughput Impact — Annotated

The following must be treated as acceptance criteria, not just
observations. Overall core-sync throughput must be sustained or
increased across every row — no metric may silently regress in the
shipped implementation.

| **Metric**                                         | **Before Fix**                                       | **After Fix (Both Sides)**                                                                 | **Direction**             |
|----------------------------------------------------|------------------------------------------------------|--------------------------------------------------------------------------------------------|---------------------------|
| Small-file burst throughput (~40,000+/hr baseline) | ~40,000 files/hr                                     | ~39,500–39,900 files/hr (≈1–2% cost)                                                       | Sustained (≤ 2% variance) |
| Huge-file success rate                             | 0% (0/103 observed, Test \#2)                        | ~95–100% (self-heals via retries)                                                          | Increased                 |
| Huge-file dispatch latency                         | ~0 ms (but fails)                                    | +1–3s typical, ≤12s worst case, once per file                                              | Acceptable trade-off      |
| Transfer speed once dispatched (MB/s)              | Baseline                                             | Unaffected — gates sit outside parallel chunk loops                                        | Sustained                 |
| Transfer / checksum accuracy                       | Verified after the fact only                         | Verified before file is visible under real name (receiver) and before read starts (sender) | Increased                 |
| Disk usage pattern (receiver)                      | Full pre-allocation under real name                  | Identical size reservation, staged under temp name                                         | Sustained                 |
| Watcher / duplicate-detection load                 | Guard windows required for every receiver write      | Reduced — real filename appears only once complete                                         | Reduced (positive)        |
| Aggregate files/hour, mixed real workload          | Nominal 40,000, silently excludes huge-file failures | ~39,900+, huge files now counted as real successes                                         | Increased (effective)     |
| Cross-platform reliability                         | Windows-only failure mode, unhandled                 | Explicit Windows / POSIX split, no over-trusted signal                                     | Increased                 |

*Estimates are back-of-envelope, derived from the existing config
constants and the reported ~40,000 files/hr burst baseline — not a
benchmark run. They must be confirmed empirically before merge (see
Section 6).*

5\. Cautions

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Do not apply the gate
unconditionally</strong></p>
<p>• Applying the full stability-polling loop (Layer 2a) to every file,
including small ones, will visibly regress the ~40,000 files/hr burst
case. The size-conditional branch via is_huge_payload() is not optional
— it is the mechanism that keeps small-file throughput intact.</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Windows/POSIX are not interchangeable
here</strong></p>
<p>• The exclusive-open probe (Layer 2b) is a real proof on Windows but
is not a reliable signal on POSIX, where mandatory locks are not
enforced by default. Do not port the Windows probe logic to POSIX and
assume equivalent guarantees — POSIX must lean on the stability check
plus the existing checksum-mismatch safety net.</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Do not touch the parallel chunk
engine</strong></p>
<p>• Both fixes are deliberately designed as thin wrappers (a gate on
the sender, a staging rename on the receiver) around the existing
ThreadPoolExecutor chunk read/write logic. Do not refactor the parallel
chunk-transfer mechanism itself while implementing this — doing so
reintroduces exactly the kind of regression risk this plan was designed
to avoid.</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Retry policy must stay unified</strong></p>
<p>• Do not invent a second set of retry/backoff constants for the
sender's new chunk-read retry. Reuse MAX_CHUNK_RETRY_ATTEMPTS /
CHUNK_RETRY_BASE_DELAY_SECONDS / CHUNK_RETRY_MAX_DELAY_SECONDS from
config.py. Two divergent retry policies on either end of the same pipe
is a maintenance hazard and will make future debugging of transfer
failures materially harder.</p></td>
</tr>
</tbody>
</table>

6\. Validation Plan (Required Before Merge)

- Reuse the existing before/after harness pattern from
  vtest_race_suite.py (see test_inventory_throughput_comparison) to
  measure old-elapsed vs. new-elapsed.

- Burst test: 1,000+ small files (\<4 chunks each), timed old watcher
  path vs. new gated path — confirm throughput stays within ~1–2% of
  baseline.

- Huge-file repro: recreate the original Test \#2 conditions (large
  file, slow/simulated writer) and confirm chunks now succeed at or near
  100% instead of 0/103.

- Receiver repro: download a huge file while a separate process/watcher
  observes the destination folder; confirm the final filename never
  appears until the atomic rename, and that no partially-written bytes
  are ever visible under it.

- Run existing suites (test_concurrency_fix.py,
  test_throttle_monitor_section7\*.py) to confirm no regression to
  Section 7's existing passing coverage.

- Only after empirical numbers are captured should the estimates in
  Section 4 be replaced with measured values in the release notes.

7\. Notes for Future Developers

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>READ THIS BEFORE MODIFYING watcher.py, sync_ops.py, or
apply_ops.py</strong></p>
<p>• The huge/small split used here (is_huge_payload()) is the same
convention already used by state.py (TRANSFER_SEMAPHORE vs
LARGE_PAYLOAD_SEMAPHORE) and throttle_monitor.py (files/sec vs MB/s
baselines, Section 5C-i). If you add a new huge-payload-aware behavior
anywhere in sync_engine, branch on config.is_huge_payload() — do not
introduce a new size threshold. HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD in
config.py is the single source of truth for what “huge” means
system-wide.</p></td>
</tr>
</tbody>
</table>

- The sender-side gate is a dispatch-time check, not a per-chunk check —
  its cost is O(1) per file, not O(chunks). Keep it that way; moving any
  part of it inside the ThreadPoolExecutor loop will reintroduce a
  per-chunk cost that scales badly on huge files.

- The receiver's staging-file rename removes most of the need for the
  \_mark_receiver_path / \_unmark_receiver_path timer-based guard on
  CREATE — but do not remove that guard outright without checking
  RENAME/MOVE and DELETE paths, which still rely on it (see apply_ops.py
  lines handling old_path/new_path marking).

- If a future platform target is added (e.g. a Linux/macOS-native
  receiver or sender build), re-verify the Layer 2b assumption
  explicitly — do not assume Windows sharing-violation semantics apply.
  This was a deliberate platform split, not an oversight to “clean up”
  later.

- Any future change to MAX_CHUNK_RETRY_ATTEMPTS or the backoff constants
  affects both the sender's new read-retry path and the receiver's
  existing write-retry path simultaneously — that coupling is
  intentional; treat it as one shared policy, not two independent ones
  to tune separately.

- Throughput regression check: any future change to the
  watcher/gate/apply_ops paths described in this document should be
  benchmarked against the Section 4 metrics table before merging — the
  standing requirement is that overall core-sync throughput must be
  sustained or increased, never silently regressed.

*End of document — MPSAS Concurrency Fix Developer Guide*
