# MPSAS v25.8F — MultiGate Phase 1, Section 1I (Post-1F Correction: Inbound Chunk-Level Concurrency Gate)

Companion: `MPSAS_Phase1_Developer_Guide.docx`, new Section 1I (this
release adds it — it did not exist in the original 1A–1H breakdown).
Corrects `MultiGate_Status_and_Roadmap.docx` and
`CHANGES_v25.8E.md`, both of which incorrectly stated that Phase 1's
outbound *and* inbound dispatch gaps were fully closed as of v25.8E.

**This release is a bug-fix release, not new scope.** v25.8E declared
Phase 1 complete. An external code audit (verifying against source,
not against the v25.8E documentation's own claims — the same method
`MultiGate_Status_and_Roadmap.docx` itself insists on) found that
Section 1F only closed half of the inbound gap it claimed to close.
This release closes the other half and corrects every document that
repeated the incomplete claim.

## What was actually wrong (confirmed by code, not assumed from docs)

Section 1F (`CHANGES_v25.8C.md`) replaced `apply_ops.py`'s bare
`threading.Thread(target=_download_file_chunks, ...).start()` — the
**per-file** dispatch — with `DOWNLOAD_POOL.submit()`. That part was,
and remains, correct: `DOWNLOAD_POOL` genuinely bounds how many files
download at once.

What 1F's own scope never mentioned, and its acceptance test
(`tests/test_apply_ops_section1f.py`) never exercised: **inside**
`_download_file_chunks()` — the function each `DOWNLOAD_POOL` worker
runs as its task body — every batch of ready chunks was still
dispatched through a hardcoded `ThreadPoolExecutor(max_workers=5)`,
created fresh per batch, gated by nothing. This is the exact same
per-unit-of-work raw-thread-spawn shape Section 1E closed on the
outbound side (`sync_ops.py`) — 1F never applied the equivalent fix at
the chunk level on the inbound side, only at the file level.

Net effect: `DOWNLOAD_POOL`'s limit bounded *files* in flight, but not
the actual number of live OS threads, since each in-flight file could
independently open up to 5 more of its own. A `DOWNLOAD_POOL` limit of
1 could still produce 5 concurrent raw download threads — confirmed
directly:

```
DOWNLOAD_POOL current_limit = 1
Max concurrent raw chunk-download threads observed = 5
```

`tests/test_apply_ops_section1f.py` did not catch this because its
only test file uses exactly 1 chunk per file — a 1-chunk file never
puts more than one task into that inner `ThreadPoolExecutor`, so the
gap was never exercised by the test that was supposed to guarantee
this was fixed.

## The fix

`sync_engine/apply_ops.py`:

- New `DOWNLOAD_CHUNK_POOL` — a second, independent `ElasticWorkerPool`
  (module-level, initial limit 5 — matching the old hardcoded
  `max_workers=5` exactly, so first-tick behavior is unchanged from
  before this fix, only now live-resizable instead of frozen).
- New `resize_download_chunk_pool()` — same thin-wrapper shape as
  `resize_download_pool()`.
- `_download_file_chunks()`'s inner batch-dispatch block rewritten:
  `ThreadPoolExecutor(max_workers=5)` + `as_completed(futures)` →
  `DOWNLOAD_CHUNK_POOL.submit()` per chunk + a `queue.Queue()` for
  completion signalling — same pattern `sync_ops.py`'s
  `_upload_file_chunks()` already uses (Section 1E), for the same
  reason: `ElasticWorkerPool.submit()` is fire-and-forget, not a
  `Future`-returning API.
- `from concurrent.futures import ThreadPoolExecutor, as_completed` —
  removed from the module entirely. Confirmed by test
  (`test_no_bare_threadpoolexecutor_in_download_file_chunks`) that
  `apply_ops` no longer has either name at all, not just that the one
  call site is gone.

**Why a second pool, not routing chunks through `DOWNLOAD_POOL`
itself:** `_download_file_chunks()` is the task body a `DOWNLOAD_POOL`
worker is already running when it reaches the chunk-dispatch step — it
already occupies one of `DOWNLOAD_POOL`'s own slots, waiting on its
chunks to finish. Submitting chunk work back into that same pool risks
a self-deadlock at `DOWNLOAD_POOL`'s own limit: every worker slot
occupied by a file blocked on chunk work that can never be scheduled,
because no slot is free to run it. Two independent pools — one for
"how many files," one for "how many chunks, across every in-flight
file combined" — avoids this, the same reasoning Section 1D gave for
keeping `TRANSFER_SEMAPHORE` and `LARGE_PAYLOAD_SEMAPHORE` as two
separate pools rather than one shared one.

`sync_engine/throttle_monitor.py`:

- `_run_tick()` now resizes **four** pools per tick, not three:
  `resize_download_chunk_pool(get_gate4_limit())` added immediately
  after the existing `resize_download_pool(get_gate4_limit())` call,
  same lazy-import shape (avoids the `apply_ops.py` ↔
  `throttle_monitor.py` import cycle Section 1F's own design note
  already established the pattern for).
- Tick-end debug log line extended to report
  `download_chunk_pool_target` alongside the other three.

## Stale/incorrect comments corrected this release

Beyond the code fix itself, this release corrects three places where
comments made claims that were true when written but became false
once a later section landed, without anyone updating them — the exact
failure mode `MultiGate_Status_and_Roadmap.docx` itself named as its
"core lesson" after the original v25.7F documentation audit:

1. **`apply_ops.py`, Section 1F block comment.** Claimed `DOWNLOAD_POOL`
   "closes that gap the same way Sections 1C-1E already closed it on
   the outbound side." False as of v25.8E — corrected to explain both
   halves of the gap explicitly (file-level, closed by 1F; chunk-level,
   left open until this release) and to point at the new
   `DOWNLOAD_CHUNK_POOL` block for the rest of the fix.
2. **`state.py`, Section 1C block comment.** Said the
   semaphore-compatible shim on `TRANSFER_SEMAPHORE` was needed
   because `sync_ops.py` "is NOT touched until Section 1E, and until
   then it still does `with transfer_pool:`" — and that 1E "should
   delete this shim comment once `with TRANSFER_SEMAPHORE:` has no
   remaining call sites." 1E landed in v25.8B; the comment was never
   updated. `with transfer_pool:` has zero remaining call sites,
   confirmed by grep. Comment corrected to state plainly that the
   semaphore-compatible surface is now genuinely dead code, and why it
   hasn't been deleted outright (independent, low-risk cleanup, out of
   this release's scope).
3. **`worker_pool.py`, module docstring.** Same claim, mirrored: "This
   surface is expected to become dead code and be deleted once Section
   1E lands." Corrected to confirm 1E has landed and the prediction
   held — the surface is dead code now, not still-pending.

## Fresh full-project stale-comment sweep (this release)

Beyond the three corrections above (already known going into this
release), a fresh line-by-line pass was run across every file in
`sync_engine/` and `tests/`, specifically grepping for the patterns
that produced the earlier bugs: forward-looking language ("will be",
"until Section X", "not yet", "once X lands", "TODO", "not called
anywhere", "never consumed") cross-checked against whether the
referenced section has since landed.

**Result: no further stale comments found.** Two matches surfaced and
were checked, neither needed changes:

- `state.py`, Section 1C and 1D blocks, phrases like "`with
  transfer_pool:` (sync_ops.py, until Section 1E)" — these are
  explicitly framed in the past tense, describing the state *at the
  time 1C/1D shipped* (contrasted against "from this session onward"
  in the same paragraph), not asserting a present-tense claim. Left
  as-is; this is accurate historical framing, not staleness.
- `sync_engine/__init__.py`, "`GateSpec`/`GATE_TABLE` are still
  declared but not consumed anywhere" — checked against `gate.py`
  directly: `GATE_TABLE` is used internally by `gate.py` itself
  (`_AIMD_SOFT_GATE_NAMES`, a typo-check set) but not by
  `calibration.py`'s actual `Gate(...)` construction, which is what
  the roadmap's Phase 4 item 11 is actually asking about. The
  practical claim (calibration.py doesn't consume it) still holds;
  left unchanged as out of scope for this release (Phase 4, not
  Phase 1).

## Tests

New file, `tests/test_apply_ops_section1i.py` (4 tests):

```
tests/test_apply_ops_section1i.py
  test_no_bare_threadpoolexecutor_in_download_file_chunks ......... PASS
  test_chunk_concurrency_bounded_by_download_chunk_pool_limit ...... PASS
  test_chunk_pool_shared_correctly_across_multiple_files ........... PASS
  test_resize_download_chunk_pool_matches_established_contract ..... PASS
4/4 passed
```

- **test_no_bare_threadpoolexecutor_in_download_file_chunks** — confirms
  `apply_ops` no longer imports `ThreadPoolExecutor`/`as_completed` at
  all, not just that one call site changed.
- **test_chunk_concurrency_bounded_by_download_chunk_pool_limit** — the
  test that would have caught the original bug: a single 12-chunk file,
  `DOWNLOAD_CHUNK_POOL` limit=2, asserts observed concurrent chunk
  downloads never exceed 2. **Confirmed this test fails against the
  pre-1I code** (re-ran it against the unmodified v25.8E source before
  writing the fix: observed 5 concurrent downloads against a limit of
  2) and passes against the fix.
- **test_chunk_pool_shared_correctly_across_multiple_files** — two
  files downloading concurrently share one `DOWNLOAD_CHUNK_POOL`;
  confirms the limit bounds total chunk concurrency across both files
  combined, not per-file.
- **test_resize_download_chunk_pool_matches_established_contract** —
  same "returns new limit, never below 1" contract every other
  `resize_*()` function in this codebase already guarantees.

`tests/test_throttle_monitor_section1g.py` extended (was 4 tests, now
5): new `test_download_chunk_pool_resized_every_tick` confirms
`DOWNLOAD_CHUNK_POOL` is resized on every tick, same shape as the
existing `DOWNLOAD_POOL` test.

```
tests/test_throttle_monitor_section1g.py
  test_download_pool_resized_every_tick ............................ PASS
  test_shrinking_tick_resizes_all_three_pools ....................... PASS
  test_download_pool_resize_does_not_block_tick ..................... PASS
  test_download_chunk_pool_resized_every_tick ........................ PASS
  test_no_top_level_apply_ops_import_in_throttle_monitor .............. PASS
5/5 passed
```

## Full regression suite — re-run in full, this release

```
tests/test_apply_ops_section1f.py ............................. 3/3
tests/test_apply_ops_section1i.py (new) ....................... 4/4
tests/test_apply_ops_section6c.py .......................... 5-6/6  (pre-existing flake, see note below)
tests/test_calibration_section5a.py ......................... 12/12
tests/test_calibration_section5c_ii.py ...................... 10/10
tests/test_concurrency_fix.py ................................ PASS
tests/test_fleet_section3.py ................................ 15/15
tests/test_gate_section2.py .................................... 9/9
tests/test_gate_section6a.py .................................... 5/5
tests/test_phase1_download_baseline.py .......................... 3/3
tests/test_phase1_resize_under_load.py ........................... 3/3
tests/test_pool_split_section5c_i.py ........................ 18/18
tests/test_surgery.py ......................................... PASS
tests/test_sync_ops_section1e.py ................................ 6/6
tests/test_thread_registry.py ................................ 13/13
tests/test_throttle_monitor_section1g.py ......................... 5/5
tests/test_throttle_monitor_section4b.py ......................... 8/8
tests/test_throttle_monitor_section6b.py ......................... 5/5
tests/test_throttle_monitor_section7a.py ......................... 6/6
tests/test_throttle_monitor_section7b.py ........................ 11/11
tests/test_throttle_monitor_section7c.py ......................... 8/8
tests/test_units_section5b_ii.py ................................. 4/4
tests/test_worker_pool.py ....................................... 10/10
```

**Zero regressions from this fix.** The one flaky test
(`tests/test_apply_ops_section6c.py::test_reference_hardware_regression_end_to_end`)
was investigated specifically for this release, because Section 1I —
unlike every session since v25.8D — genuinely does touch
`_download_file_chunks()`, the exact function that test drives, so the
"unrelated to this release" reasoning `CHANGES_v25.8E.md` used no
longer trivially applies. Ran the flaky test 8× against the
**unmodified pre-1I code** and 8× against the **1I-fixed code**: **3/8
failures on the original code, same 3/8 failure rate on the fixed
code**, same error message both times (`expected exactly 1 disk_io
failure sample ... got 2`). Confirms this is the same pre-existing
wall-clock timing sensitivity documented since `CHANGES_v25.7F.md`,
not a regression introduced by this release.

## What does NOT change in this release

- Sections 1A–1H's other code — `thread_registry.py`, `worker_pool.py`
  (other than its one docstring correction), `state.py`'s two pools,
  `sync_ops.py`'s dispatch cutover, `throttle_monitor.py`'s existing
  three-pool resize logic — byte-for-byte unchanged except for the one
  new fourth resize call and its accompanying comment.
- The three real AIMD gates (admission, bandwidth, disk_io) and
  `calibration.py` — untouched.
- Fleet lease/cooldown/heartbeat logic — untouched.
- `GateSpec` / `GATE_TABLE` (`gate.py`) — untouched; Phase 4, item 11.
- The pass conditions of every pre-existing test file — none loosened,
  tightened, or edited to make this release's regression run pass.

## Modified files

- `sync_engine/apply_ops.py` — `DOWNLOAD_CHUNK_POOL`,
  `resize_download_chunk_pool()`, chunk-dispatch rewrite, corrected
  Section 1F block comment, `queue` import added, `ThreadPoolExecutor`/
  `as_completed` import removed.
- `sync_engine/throttle_monitor.py` — fourth tick-loop resize call,
  extended debug log line, module docstring updated with a Section 1I
  note.
- `sync_engine/state.py` — corrected stale Section 1C shim comment.
- `sync_engine/worker_pool.py` — corrected stale module docstring claim.
- `tests/test_apply_ops_section1i.py` — new, 4 tests.
- `tests/test_throttle_monitor_section1g.py` — extended, 4 → 5 tests.
- `MULTIGATE_STATUS_AND_ROADMAP.md` — status banner corrected (see
  below); Section 1F line item split into 1F/1I to reflect what was
  actually closed by each.
- `README.md` — status line updated to v25.8F, "Phase 1 complete"
  language qualified with a pointer to this release's correction.
- `MultiGate_Status_and_Roadmap.docx` / `MPSAS_Phase1_Developer_Guide.docx`
  — regenerated to include this release's findings and fix (external
  audit documents, corresponding to the two `.md`/`.py` sources above).
- `VERSION` — `25.8E` → `25.8F`.

## Sequencing / what's next

Phase 1 (Sections 1A–1I) is now genuinely complete — both the outbound
and inbound dispatch gaps the roadmap opened with are closed **and
verified with a test that specifically targets the failure mode that
slipped through the first time**. Nothing else in Phase 1's original
1A–1H scope is affected.

Per `MultiGate_Status_and_Roadmap.docx`'s own roadmap, what unblocks
next is unchanged from v25.8E's assessment:

- **Phase 2, Step 5** — decide whether inbound needs a dedicated AIMD
  Gate/calibration instance, or whether proxying off admission's
  ceiling (the current `get_gate4_limit()` proxy, now correctly
  applied at both the file and chunk level) is good enough in practice.
- **Phase 3** — real hardware verification gaps, unchanged.

**Process note for future sessions:** this release exists because a
section's own acceptance test matched its stated scope exactly, but
the stated scope itself was narrower than the goal the roadmap
document opened with. Passing an acceptance test proves the section
did what it said it would do — it does not by itself prove the
section's goal, as stated one level up, was fully achieved. Verify
against the roadmap's own bottom-line claim at each phase boundary,
not just against the current section's own acceptance check — the
same lesson `MultiGate_Status_and_Roadmap.docx` drew from the original
v25.7F comment-staleness audit, now shown to apply to scope-completeness
claims as well as to comments.
