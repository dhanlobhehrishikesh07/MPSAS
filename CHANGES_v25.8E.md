# MPSAS v25.8E — MultiGate Phase 1, Section 1H (Re-run + Extend the 8-Test Protocol)

Companion: `MPSAS_Phase1_Developer_Guide.docx`, Section 1H. Reference
`MultiGate_Status_and_Roadmap.docx`, Phase 1, Step 4.

This release is the eighth and final session of Phase 1. It closes
Phase 1 outright — no source-code change to `sync_engine/` ships in
this release; the work is entirely test/verification, per the guide's
own scope for this section: "Re-run the existing 8-test suite
end-to-end (unchanged pass conditions) against the Section 1A–1G code,
not just the individual unit tests each prior section already checked
in isolation. Add the two new test categories the roadmap names
explicitly: resize-under-load ... and download-baseline ..."

## What this release verifies (not builds)

Sections 1A–1G (v25.8A–v25.8D) built the actual fix: `thread_registry.py`
and `worker_pool.py` (the substrate), `TRANSFER_SEMAPHORE` /
`LARGE_PAYLOAD_SEMAPHORE` on `ElasticWorkerPool` (state.py), the
outbound cutover (`sync_ops.py`), the inbound `DOWNLOAD_POOL` cutover
(`apply_ops.py`), and the tick-loop resize hook that keeps all three
pools tracking `get_gate4_limit()` live (`throttle_monitor.py`). Section
1H's job is to prove that all seven of those sessions, taken together,
didn't silently break anything the pre-existing test suite already
guaranteed, and to add the two test categories the roadmap explicitly
flagged as still missing once a dispatch-layer rewrite of this size was
done: concurrency behavior **while pools are actively resizing under
real load**, and a **first-ever inbound throughput/concurrency
baseline** (nothing existed to baseline before Section 1F gave
`apply_ops.py` a real ceiling at all).

## 1. Re-ran the existing 8-test protocol

`tests/test_throttle_monitor_section4b.py` — the file
`MPSAS_Section4_Split_Developer_Guide.docx` Table 4B.1 originally
specified, and the concrete artifact the roadmap's "8-test protocol"
and "Tests #4–8" language both refer to:

```
tests/test_throttle_monitor_section4b.py
  1_small_file_burst ................. PASS
  2_huge_single_payload .............. PASS
  3_mixed_workload .................... PASS
  4_low_spec_device ................... PASS
  5_high_spec_device .................. PASS
  6_fleet_thundering_herd ............. PASS
  7_fault_injection_stale_lease ....... PASS
  8_clock_skew ......................... PASS
8/8 passed.
```

**Unchanged pass conditions, as required.** No assertion, threshold, or
simulated-metric target in this file was touched. This suite exercises
`Gate`/`throttle_monitor`/`fleet_client` logic directly (see that file's
own docstring, "What this file is, and isn't") — it never touches
`sync_ops.py`, `apply_ops.py`, `worker_pool.py`, or
`thread_registry.py`, so a clean pass here after Sections 1A–1G is
expected, not a strong signal by itself — the file's own tests 1/2/4/5
remain simulation proxies that still need a real reference-hardware
re-run (unchanged caveat, not new to this release; see Part 3 below).
Included here anyway because the guide's Step 4 explicitly calls for
re-running it as a checkpoint, not just the newly-added tests.

## 2. New test category — resize-under-load

`tests/test_phase1_resize_under_load.py` (new file, 3 tests). Unlike
the 8-test file above, these drive **real** dispatch code — real
`sync_ops._upload_file_chunks()` and real
`apply_ops._apply_create_file()` calls, submitted through real
`ElasticWorkerPool` instances — with a real `throttle_monitor._run_tick()`
resizing those same pools while the work is still in flight. This is
the gap `tests/test_worker_pool.py` (Section 1B) couldn't close on its
own: 1B proved a single pool's `resize()` is safe against a synthetic
workload function in isolation; nothing before this release proved the
three real, production pools stay correct when resized *together*,
*by the tick loop*, *while real uploads and downloads are actually
running through them*.

```
tests/test_phase1_resize_under_load.py
  test_outbound_survives_resize_under_load ................. PASS
  test_inbound_survives_resize_under_load ................... PASS
  test_all_three_pools_resize_together_under_combined_load .. PASS
3/3 passed
```

- **test_outbound_survives_resize_under_load** — a 12-file upload batch
  in flight, with two real ticks growing `gate4` mid-batch. All uploads
  complete, no thread hangs, and `TRANSFER_SEMAPHORE.current_limit`
  settles to exactly the final tick's resize target — no permit leak.
- **test_inbound_survives_resize_under_load** — the same shape against
  a test-local `DOWNLOAD_POOL`, resized (grow, shrink, grow) while 12
  real inbound creates are in flight. All downloads complete; the
  pool's semaphore-compatible free-permit count settles back to
  `current_limit` once every in-flight download releases — the
  explicit "no permit leak" half of `worker_pool.py`'s own resize
  contract, now checked against real dispatch rather than a synthetic
  workload function.
- **test_all_three_pools_resize_together_under_combined_load** — the
  closest single test in the whole suite to Phase 1's actual production
  shape: 8 real uploads and 8 real downloads running simultaneously,
  through three real ticks that grow gate4, force a genuine
  multiplicative-decrease (failing admission window), then recover.
  Confirms no cross-pool deadlock, all 16 transfers complete inside a
  bounded wall-clock budget, and — the specific thing Section 1G exists
  to guarantee — `DOWNLOAD_POOL.current_limit` tracks
  `TRANSFER_SEMAPHORE.current_limit` in lockstep at the end of the run,
  both equal to the final tick's own `get_gate4_limit()`.

## 3. New test category — download-baseline

`tests/test_phase1_download_baseline.py` (new file, 3 tests). The
roadmap's own wording for why this category is new: "inbound
throughput/concurrency with the new download_pool, since none existed
before." Before Section 1F, `apply_ops.py:256`'s bare, unbounded
`threading.Thread` had no `current_limit` — there was no ceiling to
baseline a measurement against. This file establishes the first one,
driving the real `_apply_create_file()` → `DOWNLOAD_POOL.submit()` →
`_download_file_chunks()` pipeline end to end (same harness shape as
`tests/test_apply_ops_section1f.py`), with only the Drive network call
faked out.

```
tests/test_phase1_download_baseline.py
  test_baseline_at_fixed_limits ............................ PASS
  test_concurrency_matches_limit_not_file_count ............ PASS
  test_baseline_recorded_for_regression_history ............ PASS
3/3 passed
```

- **test_baseline_at_fixed_limits** — measures achieved files/sec at
  `DOWNLOAD_POOL` limits of 1, 4, and 12 against a fixed simulated
  per-chunk delay (90 files, enough per worker to amortize thread
  spawn-up cost). Result this run: **31.5 files/sec at limit=1 → 140.7
  files/sec at limit=12** (≈4.5×) — confirms concurrency materially
  helps inbound throughput, the actual question Phase 2, Step 5
  ("decide whether inbound needs its own AIMD instance ... or whether
  proxying off admission's ceiling is good enough") needs data for.
- **test_concurrency_matches_limit_not_file_count** — 40 concurrent
  inbound creates against a pool limit of 6 (well beyond Section 1F's
  own 9-file acceptance check): all 40 complete, observed concurrency
  never exceeds 6.
- **test_baseline_recorded_for_regression_history** — logs one
  representative baseline run (limit=5, 30 files) to
  `logs/section4b_test_results.jsonl` as `"10_download_baseline"` — the
  same file the pre-existing 8-test protocol already writes to, per
  that file's own "these 8 should become a permanent regression suite"
  convention (`MPSAS_Section4_Split_Developer_Guide.docx` 4B.1), now
  extended to the inbound side for the first time. This run:
  **154 files/sec, max_concurrent=5, 30/30 completed.**

**Same honesty convention as the pre-existing 8-test file.** Every
metrics dict recorded by this new file carries an explicit
`"simulation proxy"` note: this in-process harness fakes the Drive
network call the same way `test_throttle_monitor_section4b.py`'s tests
1/2/4/5 fake real transfer speed. These numbers are a repeatable,
code-verified *shape* (concurrency helps, ceiling holds), not a
real-hardware download-speed baseline — that capture is still Phase 3's
job (see Part 3 below), now with a concrete harness and log format
ready for it to slot real numbers into.

## Full regression suite — re-run in full, this release

Every existing standalone test file re-run individually after adding
the two new files above:

```
tests/test_apply_ops_section1f.py ............................. 3/3
tests/test_apply_ops_section6c.py .......................... 5-6/6  (see note below)
tests/test_calibration_section5a.py ......................... 12/12
tests/test_calibration_section5c_ii.py ...................... 10/10
tests/test_concurrency_fix.py ................................ PASS
tests/test_fleet_section3.py ................................ 15/15
tests/test_gate_section2.py .................................... 9/9
tests/test_gate_section6a.py .................................... 5/5
tests/test_phase1_download_baseline.py (new) ................... 3/3
tests/test_phase1_resize_under_load.py (new) .................... 3/3
tests/test_pool_split_section5c_i.py ........................ 18/18
tests/test_surgery.py ......................................... PASS
tests/test_sync_ops_section1e.py ............................... 6/6
tests/test_thread_registry.py ............................... 13/13
tests/test_throttle_monitor_section1g.py ....................... 4/4
tests/test_throttle_monitor_section4b.py ........................ 8/8
tests/test_throttle_monitor_section6b.py ....................... 5/5
tests/test_throttle_monitor_section7a.py ....................... 6/6
tests/test_throttle_monitor_section7b.py ...................... 11/11
tests/test_throttle_monitor_section7c.py ....................... 8/8
tests/test_units_section5b_ii.py ............................... 4/4
tests/test_worker_pool.py ...................................... 10/10
```

**Zero regressions from Phase 1 as a whole.** The one flaky test
(`tests/test_apply_ops_section6c.py::test_reference_hardware_regression_end_to_end`)
is the same previously-documented real-wall-clock timing sensitivity
called out in `CHANGES_v25.7F.md`, `CHANGES_v25.8A.md`,
`CHANGES_v25.8B.md`, `CHANGES_v25.8C.md`, and `CHANGES_v25.8D.md` —
unrelated to this release for the same reason each of those noted:
that test drives `_download_file_chunks()` directly on its own
`threading.Thread`, never through `_run_tick()`, `resize_download_pool()`,
or `DOWNLOAD_POOL`, so nothing any Phase 1 session touched is anywhere
in its call path. Re-ran it 5× in isolation this session: **5/5
passed** — no repeat of the timing-dependent failure this pass.

## What does NOT change in this release

- No file under `sync_engine/` is modified. Sections 1A–1G's code
  (`thread_registry.py`, `worker_pool.py`, `state.py`'s two pools,
  `sync_ops.py`'s dispatch cutover, `apply_ops.py`'s `DOWNLOAD_POOL`,
  `throttle_monitor.py`'s tick-loop resize hook) is byte-for-byte
  unchanged.
- The three real AIMD gates (admission, bandwidth, disk_io) and
  `calibration.py` — untouched, same as every Phase 1 release.
- Fleet lease/cooldown/heartbeat logic — untouched.
- `GateSpec` / `GATE_TABLE` (`gate.py`) — untouched; Phase 4, item 11.
- The pass conditions of every pre-existing test file — none were
  loosened, tightened, or otherwise edited to make this release's
  regression run pass.

## New files

- `tests/test_phase1_resize_under_load.py` — resize-under-load
  acceptance tests (see Part 2 above).
- `tests/test_phase1_download_baseline.py` — download-baseline
  acceptance tests (see Part 3 above).

## Modified files

- `MULTIGATE_STATUS_AND_ROADMAP.md` — new v25.8E update note at the
  top; Phase 1's roadmap checklist item 4 flipped from "NEXT" to
  "DONE"; Phase 1 marked closed. Part 3's "the pre-existing big gap" is
  now stale in full — both the outbound and inbound dispatch gaps it
  originally opened with are closed and verified, and Phase 1's own
  8-test-protocol re-run plus the two new test categories are recorded.
- `README.md` — status line updated from "through Section 1G of 1H" to
  "Phase 1 complete (v25.8E)"; roadmap/changelog pointers unchanged.
- `VERSION` — `25.8D` → `25.8E`.

## Sequencing / what's next

Per `MPSAS_Phase1_Developer_Guide.docx` §3, 1H depends on 1A–1G (all
landed, v25.8A–v25.8D) — done. **Phase 1 is now complete.**

Per `MultiGate_Status_and_Roadmap.docx`'s own roadmap, what unblocks
next:

- **Phase 2, Step 5** — decide whether inbound needs a dedicated AIMD
  Gate/calibration instance, or whether proxying off admission's
  ceiling (the current `get_gate4_limit()` proxy) is good enough in
  practice. This release's download-baseline data (Part 3 above) is the
  first real input to that decision — though, per its own honesty note,
  a real-hardware capture (not just this in-process simulation) should
  inform the final call.
- **Phase 3** — real hardware verification gaps: a 2nd/3rd device to
  run the reference-hardware halves of Tests #1/2/4/5, deliberately
  exercise 7C-5, and run one full combined 8-test end-to-end pass on
  real hardware (never done as a single real-hardware pass, per the
  roadmap's own Part 3 note) — now with the resize-under-load and
  download-baseline categories added to what that combined pass should
  also cover.

Phase 1 (Sections 1A–1H) is complete as of this release:
1A–1D → v25.8A, 1E → v25.8B, 1F → v25.8C, 1G → v25.8D, 1H → v25.8E (this
release).
