# MultiGate — Current Status & Remaining Work

> **v25.8F update — CORRECTION to v25.8E's completion claim. Phase 1 is
> NOW genuinely complete; it was not, as of v25.8E.** See
> `CHANGES_v25.8F.md` for the full account. An external code audit
> (verifying against source, not against this document's own prior
> claims — the same method this document has insisted on since the
> original v25.7F comment-staleness pass) found that Section 1F only
> closed HALF of the inbound dispatch gap: it replaced the per-FILE
> `threading.Thread` with `DOWNLOAD_POOL.submit()` correctly, but
> `_download_file_chunks()` — the function each `DOWNLOAD_POOL` worker
> runs — still opened its own hardcoded
> `ThreadPoolExecutor(max_workers=5)` per batch of chunks, completely
> ungated. Verified directly: with `DOWNLOAD_POOL` resized to limit=1, a
> single multi-chunk file still produced 5 concurrent raw download
> threads. `tests/test_apply_ops_section1f.py` never caught this because
> its only test file used exactly 1 chunk per file. **This release
> (Section 1I, new) adds a second, independent pool —
> `DOWNLOAD_CHUNK_POOL` — closing the chunk-level gap the same way
> Section 1E closed it on the outbound side, with a new test
> (`tests/test_apply_ops_section1i.py`) confirmed to fail against the
> pre-fix code and pass against the fix.** Three additional stale
> comments (in `apply_ops.py`, `state.py`, `worker_pool.py`) that made
> claims true when written but false once a later section landed —
> without being updated — were also corrected this release; see
> `CHANGES_v25.8F.md`'s "Stale/incorrect comments corrected" section.
> **The v25.8E banner immediately below this one is now known-incorrect
> on the specific claim it makes about the inbound gap being fully
> closed — left in place, unedited, as the historical record of what
> was claimed and when, per this document's own "keep documentation and
> code in the same commit" principle; do not treat it as current.**

> **v25.8E update — Phase 1 is COMPLETE.** Section 1H (re-run + extend
> the 8-test protocol) is now LIVE — see `CHANGES_v25.8E.md` and
> `MPSAS_Phase1_Developer_Guide.docx` §Section 1H. No `sync_engine/`
> source file changed in this release; 1H is verification only. The
> pre-existing 8-test protocol (`tests/test_throttle_monitor_section4b.py`,
> tests 1–8) was re-run end-to-end against the full Section 1A–1G code
> with unchanged pass conditions — 8/8 passed. Two new test categories
> the roadmap named explicitly were added: **resize-under-load**
> (`tests/test_phase1_resize_under_load.py` — real uploads/downloads
> driven through real dispatch code while a real tick resizes all three
> pools mid-flight; 3/3 passed) and **download-baseline**
> (`tests/test_phase1_download_baseline.py` — the first-ever measured
> inbound throughput/concurrency numbers for `DOWNLOAD_POOL`, since none
> existed before Phase 1; 3/3 passed, ~4.5× throughput scaling observed
> from pool limit 1 → 12 in-process). The full pre-existing regression
> suite was re-run in full alongside these — zero regressions; see
> `CHANGES_v25.8E.md` for the complete per-file breakdown. **Both
> outbound (`sync_ops.py`) and inbound (`apply_ops.py`) dispatch now
> have real, live-resizable concurrency ceilings, verified under load —
> the single highest-priority gap this document originally opened with
> is closed.** Next up: Phase 2, Step 5 (dedicated inbound Gate
> decision) and Phase 3 (real hardware verification) — see the roadmap
> below.

> **v25.8D update:** Phase 1, Section 1G is now LIVE — see
> `CHANGES_v25.8D.md` and `MPSAS_Phase1_Developer_Guide.docx` §Section 1G.
> `sync_engine/throttle_monitor.py`'s `_run_tick()` now resizes **three**
> pools every tick, not two: the existing
> `resize_transfer_semaphore(get_gate4_limit())` and
> `resize_large_payload_semaphore(large_target)` calls are joined by
> `apply_ops.resize_download_pool(get_gate4_limit())` — turning Section
> 1F's one-time, server-start-only sizing of `DOWNLOAD_POOL` into an
> ongoing, live resize on the same `get_gate4_limit()` proxy. The
> `resize_download_pool()` import is deliberately lazy (function-local,
> inside `_run_tick()`, not this module's top-level import block) so the
> one-way edge `apply_ops.py` → `throttle_monitor.py` (Section 1F's own
> design-decision note) stays load-order-independent rather than merely
> conventional — see `CHANGES_v25.8D.md`'s "Design decision" section.
> **`DOWNLOAD_POOL` now tracks the live gate state exactly like
> `TRANSFER_SEMAPHORE`/`LARGE_PAYLOAD_SEMAPHORE` already did** — Phase
> 1's Step 3 ("size initial value off `get_gate4_limit()` as a rough
> proxy") is now paired with Step 4's ongoing per-tick upkeep. This is
> still the `get_gate4_limit()` proxy, not a dedicated inbound gate —
> that decision is Phase 2, Step 5, once real download-side baseline
> data exists. Next action: Section 1H (re-run + extend the 8-test
> protocol).

> **v25.8C update:** Phase 1, Section 1F is now LIVE — see
> `CHANGES_v25.8C.md` and `MPSAS_Phase1_Developer_Guide.docx` §Section 1F.
> `sync_engine/apply_ops.py`'s `_apply_create_file_body()` no longer opens
> a bare, fully-unbounded `threading.Thread(target=_download_file_chunks,
> ...)` per incoming file (Part 3's second bullet below, "Inbound dispatch
> ... fully unbounded," is now stale as of this release — left in place
> rather than silently deleted, per this file's own Part 1 precedent; see
> the corrected note right after it). Every inbound file CREATE is now
> dispatched through a new `DOWNLOAD_POOL.submit()` call — a third
> `ElasticWorkerPool` instance, this one living in `apply_ops.py`'s own
> module rather than `state.py` (see `CHANGES_v25.8C.md`'s "Design
> decision" section for why — a genuine import-cycle risk with
> `throttle_monitor.py`, not just a style choice), initially sized off
> `throttle_monitor.get_gate4_limit()` as a rough proxy. **Inbound now has
> a real concurrency ceiling for the first time** — the single
> highest-priority gap this whole roadmap document opens with is closed
> on both directions as of this release. Not yet resized on an ongoing
> basis by `throttle_monitor.py`'s tick (that's Section 1G, next); the
> pool's size is currently fixed at whatever `get_gate4_limit()` returned
> at server-start time.

> **v25.8B update:** Phase 1, Section 1E is now LIVE — see
> `CHANGES_v25.8B.md` and `MPSAS_Phase1_Developer_Guide.docx` §Section 1E.
> `sync_engine/sync_ops.py`'s `_upload_file_chunks()` no longer opens
> `with transfer_pool:` around a fresh, inline
> `ThreadPoolExecutor(max_workers=5)` per file (Part 3's first bullet
> below is now stale as of this release — left in place rather than
> silently deleted, per this file's own Part 1 precedent; see the
> corrected note right after it). Every chunk is now dispatched through
> `TRANSFER_SEMAPHORE.submit()` / `LARGE_PAYLOAD_SEMAPHORE.submit()` (the
> `ElasticWorkerPool` instances v25.8A wired up), with completion
> signalled back over a plain `queue.Queue` instead of
> `as_completed(futures)`. **`apply_ops.py` is still fully untouched** —
> inbound remains the only completely ungated dispatch path
> (`apply_ops.py:256`). Next action: Section 1F (inbound `download_pool`
> cutover, `apply_ops.py`).

> **v25.8A update:** Phase 1, Sections 1A–1D are now LIVE — see
> `CHANGES_v25.8A.md` and `MPSAS_Phase1_Developer_Guide.docx`.
> `sync_engine/thread_registry.py` and `sync_engine/worker_pool.py` now
> exist and are unit-tested (Part 3's bullet below calling them "does not
> exist" is now stale as of this release — left in place rather than
> silently deleted, per this file's own Part 1 precedent of correcting
> stale claims explicitly rather than rewriting history; see the
> corrected note right after that bullet). `TRANSFER_SEMAPHORE` and
> `LARGE_PAYLOAD_SEMAPHORE` (`state.py`) are now backed by
> `ElasticWorkerPool` internally, with their external contract fully
> preserved. **`sync_ops.py` and `apply_ops.py` are still untouched** —
> the actual dispatch-site cutover is Sections 1E/1F, not yet done. Next
> action: Section 1E (outbound cutover, `sync_ops.py`).

**Last verified:** direct code inspection, word-by-word against actual call
sites — not against what any comment or prior changelog claimed. Every
statement below was confirmed with `grep`/`view` before being written down.

This document exists because the in-code comments and section docstrings
had drifted from reality: several said "not called anywhere" / "doesn't
exist yet" about code paths that are now live and running by default.
Those comments have been corrected in place (see Part 1). This file is the
single current source of truth for what's actually live vs. actually still
open — the `CHANGES_v25.X.md` files are left untouched as historical
changelogs (each was accurate *at that release*; rewriting them would make
the history wrong, not right).

---

## Part 1 — Stale comments found and fixed (code, this pass)

All nine were the same root pattern: written when `start_monitor()` was
genuinely opt-in, never updated after `threads.py:81` started calling it
unconditionally on every server start. Confirmed fixed in place:

| # | File : Line(s) | What was stale |
|---|---|---|
| 1 | `sync_engine/state.py:235` | Claimed throttle_monitor.py "doesn't exist until Section 4" |
| 2 | `sync_engine/state.py:374` | `record_file_completed()` called an "inert hook" |
| 3 | `sync_engine/calibration.py:15–18` | Claimed calibration "NOT wired into app startup" |
| 4 | `sync_engine/calibration.py:826` | Claimed `run_startup_calibration()` "NOT called automatically" |
| 5 | `sync_engine/fleet_client.py:139–140` | Claimed `MONITOR_TICK_INTERVAL` "doesn't exist yet" |
| 6 | `sync_engine/fleet_client.py:439–441` | Claimed `write_heartbeat()` has no automatic cadence |
| 7 | `sync_engine/fleet_client.py:465` | Claimed `reclaim_stale_leases()` has no automatic cadence |
| 8 | `sync_engine/apply_ops.py:635–636` | Called the completion-tracker feed "inert" |
| 9 | `sync_engine/sync_ops.py:310` | Same "inert" claim |

Also corrected earlier this session (different pass, same root cause):
`sync_engine/__init__.py` (4 import-block comments), `sync_engine/gate.py`
(Section 2 discussion), `sync_engine/fleet_client.py` (module docstring +
`apply_token_refill()` docstring), `sync_engine/throttle_monitor.py`
(module docstring + `start_monitor()` docstring).

**Net effect:** every "is this actually running" comment in `sync_engine/`
now matches the real call graph as of this commit.

---

## Part 2 — Genuinely pending work (confirmed still open, marked `PENDING` in code)

These are **not** documentation drift — the described gap is real, verified
against the code, not the comment. Each is now marked `PENDING` at its
location so it's visible without cross-referencing this file.

### P1. Fleet quota defaults are still guesses
**Where:** `sync_engine/fleet_client.py:130–142`
`DEFAULT_QUOTA_TOKENS_MAX = 1000`, `DEFAULT_QUOTA_REFILL_RATE = 5` are
conservative placeholders, confirmed still in live use (not just as a
fallback — `init_fleet_quota()` and `apply_token_refill()` both use them
directly whenever Firebase doesn't already have a value). Never replaced
with Drive's real documented per-100s/per-day quota.
**To close:** look up Drive's actual API quota for this project, hard-code
it with a comment linking the source doc (guide 2.3 Gate 3's own
instruction), same treatment `AVG_WORKER_MB_FOOTPRINT_ESTIMATE` still needs
(see P4).

### P2. `compute_resume_delay()` is dead code
**Where:** `sync_engine/fleet_client.py:417–437`
Fully implemented and unit-tested in isolation
(`tests/test_fleet_section3.py`), but **zero call sites** in
`throttle_monitor.py` or anywhere outside tests — confirmed by grep. A
device coming off a shared fleet cooldown currently re-tests its limit
immediately, with no jitter, which is exactly the small-scale
thundering-herd risk this function exists to prevent.
**To close:** in `throttle_monitor.py`'s `_run_tick()`, detect the tick
where a cooldown this device was honoring has just expired, and call
`fleet_client.compute_resume_delay(tick_interval)` to delay that device's
next increase by the returned amount instead of resuming immediately.

### P3. Fleet-cooldown-aware calibration never actually checks fleet cooldown
**Where:** `sync_engine/calibration.py:332–356` (`_fleet_cooldown_active()`)
cross-referenced with `sync_engine/state.py:313`
The wiring is real — `_fleet_cooldown_active(project)` really does call
`fleet_client.is_global_cooldown_active(project)` when given a project. But
the only real production call site, `state.py:313`
(`calibration.run_startup_calibration()`), calls it with **no arguments at
all**, so `project` defaults to `None` and `_fleet_cooldown_active()`
always returns `False`. "Don't calibrate under fleet load" (guide 2.4
caution box) is not enforced in practice.
**To close:** `state.py:313` needs a real project to pass. Since
calibration runs once at process start (before any specific project sync
session is necessarily active), this needs a design decision, not just a
one-line fix — see Roadmap item R5 below.

### P4. `largest_expected_file_mb` calibration input is still a guess
**Where:** `sync_engine/calibration.py:822–837` (`run_startup_calibration()`)
Defaults to `DISK_TEST_MB * 4` (200MB). The one real call site
(`state.py:313`) never overrides it, so calibration always runs against
this guess, never a real measured largest-expected-file figure for the
actual workload.
**To close:** once real usage data exists (or is estimated from a project's
existing inventory), pass the real figure through explicitly at the
`state.py:313` call site.

---

## Part 3 — The pre-existing big gap (unchanged by this pass — still fully open)

This is unrelated to the comment-staleness issue above; it's the actual
correctness/scaling risk identified earlier and **not touched by this
session's edits**:

- `sync_engine/sync_ops.py:85` — outbound dispatch is still a raw
  `threading.Thread` per file, gated only deep inside
  (`sync_ops.py:246`) — thousands of real OS threads can spawn before any
  gate limits them. **[PARTIALLY STALE as of v25.8B — the "gated only
  deep inside" half is fixed: `_upload_file_chunks()`'s internal chunk
  fan-out is no longer a fresh, unbounded `ThreadPoolExecutor(max_workers=5)`
  per file, it's `transfer_pool.submit()` per chunk against a shared,
  live-resizable `ElasticWorkerPool` — see `CHANGES_v25.8B.md`. The
  outer per-file `threading.Thread` at line 85 itself is UNCHANGED and
  out of Section 1E's scope per the guide (it's a lightweight
  orchestration thread, not a heavy worker, now that the 5-raw-threads-
  per-file problem underneath it is gone) — kept here unedited, same as
  this file's own Part 1 policy.]**
- `sync_engine/apply_ops.py:256` — inbound has **zero** concurrency gate —
  no semaphore, nothing, fully unbounded, contaminating this device's own
  gate readings while outbound is throttled. **[STALE as of v25.8C — the
  bare `threading.Thread(target=_download_file_chunks, ...)` at this line
  is gone. `_apply_create_file_body()` now dispatches every inbound file
  through a new `DOWNLOAD_POOL.submit()` call — a third `ElasticWorkerPool`
  instance, living in `apply_ops.py`'s own module (a deliberate, documented
  departure from `TRANSFER_SEMAPHORE`/`LARGE_PAYLOAD_SEMAPHORE`'s `state.py`
  home — see `CHANGES_v25.8C.md`'s "Design decision" section for the
  import-cycle reasoning), initially sized off `get_gate4_limit()`. Not
  yet resized on an ongoing basis — that was Section 1G.
  **[FURTHER UPDATED as of v25.8D — now resized on an ongoing basis
  too: `throttle_monitor.py`'s `_run_tick()` calls
  `apply_ops.resize_download_pool(get_gate4_limit())` every tick,
  alongside the existing `resize_transfer_semaphore()` /
  `resize_large_payload_semaphore()` calls. See the update note at the
  top of this file and `CHANGES_v25.8D.md`.]** **[VERIFIED as of
  v25.8E — Section 1H drove real uploads/downloads through both
  dispatch paths simultaneously while a real tick resized all three
  pools mid-flight (`tests/test_phase1_resize_under_load.py`) and
  established the first-ever inbound throughput/concurrency baseline
  (`tests/test_phase1_download_baseline.py`). Both directions confirmed
  under load, not just at rest. See `CHANGES_v25.8E.md`.]** **[WRONG as
  of v25.8E — the "Both directions confirmed" claim two sentences above
  is incomplete. `DOWNLOAD_POOL.submit()` genuinely bounds how many
  FILES download at once, but every `DOWNLOAD_POOL` worker still ran
  `_download_file_chunks()`, which contained its OWN hardcoded
  `ThreadPoolExecutor(max_workers=5)` for every batch of ready chunks —
  a second, completely independent burst of raw OS threads that a
  `DOWNLOAD_POOL` limit of even 1 did not constrain. Confirmed directly:
  `DOWNLOAD_POOL` at limit=1, single multi-chunk file, 5 concurrent
  chunk-download threads observed anyway.
  `tests/test_apply_ops_section1f.py` never caught this because its
  only test file uses 1 chunk per file. **[CORRECTED as of v25.8F — a
  second, independent `ElasticWorkerPool`, `DOWNLOAD_CHUNK_POOL`, now
  gates the chunk-level dispatch too, the same way `TRANSFER_SEMAPHORE`
  and `LARGE_PAYLOAD_SEMAPHORE` are two separate pools rather than one
  shared one. The hardcoded `ThreadPoolExecutor(max_workers=5)` is gone
  from `apply_ops.py` entirely. New test
  `tests/test_apply_ops_section1i.py` confirmed to fail against the
  pre-fix code and pass against the fix. See `CHANGES_v25.8F.md`.
  Inbound now genuinely has a real concurrency ceiling at both the file
  and chunk level.]**]** Kept here
  unedited, same as this file's own Part 1 policy.]**
- `sync_engine/worker_pool.py` / `sync_engine/thread_registry.py` — the
  proposed fix — **do not exist**, confirmed by `find`. **[STALE as of
  v25.8A — both now exist, see the update note at the top of this file
  and `CHANGES_v25.8A.md`. Kept here unedited, same as this file's own
  Part 1 policy: corrected via an explicit note, not a silent rewrite.]**
- `GateSpec` / `GATE_TABLE` (`sync_engine/gate.py`) — declared, still
  never consumed anywhere, confirmed by grep.
- Section 5D (real throughput-floor-breach enforcement action) — no code
  exists. `ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT` is `False` and flipping it
  does nothing but log.
- Section 5E (deeper `fleet_client.py` work) — no code exists, never
  scoped precisely enough to implement.
- 7C‑5 (decrease-after-probe logic) — exists, never deliberately exercised
  on real hardware.
- Tests #4–8 (low/high-spec, fleet thundering-herd, fault injection, clock
  skew) — never run; need a 2nd/3rd real device.

---

## Roadmap — full remaining procedure to fully complete the MultiGate engine

Ordered by priority / dependency. This supersedes the earlier draft plan —
same structure, updated with P1–P4 above folded in at the right points.

### Phase 1 — Close the concurrency-dispatch gap (highest priority, biggest correctness risk)
Sub-sessions per `MPSAS_Phase1_Developer_Guide.docx` §2 (1A–1H):

1. ✅ **DONE (v25.8A)** — Build `sync_engine/thread_registry.py` — the
   substrate `worker_pool.py` depends on. (Guide Section 1A.)
2. ✅ **DONE (v25.8A)** — Build `sync_engine/worker_pool.py`
   (`ElasticWorkerPool`), and wire it behind both `TRANSFER_SEMAPHORE` and
   `LARGE_PAYLOAD_SEMAPHORE` in `state.py` (Guide Sections 1B, 1C, 1D).
   `resize_transfer_semaphore()` / `resize_large_payload_semaphore()`
   keep their exact external contract — no other module needed to change.
   - ✅ **DONE (v25.8B)** — **Section 1E**: outbound dispatch cutover —
     `sync_ops.py`'s `_upload_file_chunks()` no longer opens
     `with transfer_pool:` around an inline
     `ThreadPoolExecutor(max_workers=5)`; every chunk now dispatches via
     `TRANSFER_SEMAPHORE.submit()` / `LARGE_PAYLOAD_SEMAPHORE.submit()`
     (routed by the same `is_huge_payload()` classifier as before), with
     completion collected over a `queue.Queue`. Per-chunk logic (retry-
     with-backoff read, disk_io/bandwidth reporting split, the
     50%-failure abort threshold, chunk_payload assembly) is unchanged.
     `sync_ops.py:85`'s outer per-file `threading.Thread` is unchanged —
     out of this section's scope, see Part 3's corrected note above.
   - ⚠️ **DONE (v25.8C), but INCOMPLETE — corrected v25.8F** —
     **Section 1F**: inbound `download_pool` cutover —
     `apply_ops.py`'s `_apply_create_file_body()` no longer opens a
     bare, unbounded `threading.Thread(target=
     _download_file_chunks, ...)` per file; every inbound CREATE now
     dispatches via a new `DOWNLOAD_POOL.submit()` call, a third
     `ElasticWorkerPool` instance living in `apply_ops.py`'s own module
     (not `state.py` — see `CHANGES_v25.8C.md`'s design-decision note),
     initially sized off `get_gate4_limit()`. The ready-event-before-
     dispatch ordering guarantee (Surgery 1) is preserved. **This only
     closed the per-FILE half of the inbound gap.** The per-CHUNK half
     — a hardcoded `ThreadPoolExecutor(max_workers=5)` inside
     `_download_file_chunks()` itself, gated by nothing — was left open
     and incorrectly described (both here and in `CHANGES_v25.8C.md`)
     as closed. See Section 1I, immediately below, for the correction.
   - ✅ **DONE (v25.8F)** — **Section 1I** (new — not in the original
     1A–1H breakdown; added to fix what 1F left open): a second,
     independent `ElasticWorkerPool` — `DOWNLOAD_CHUNK_POOL` — now
     gates the chunk-level dispatch inside `_download_file_chunks()`
     the same way Section 1E gated it on the outbound side. The
     hardcoded `ThreadPoolExecutor(max_workers=5)` is gone from
     `apply_ops.py` entirely (confirmed: the module no longer imports
     `ThreadPoolExecutor` or `as_completed` at all). Verified with a
     proof-of-concept before the fix (`DOWNLOAD_POOL` at limit=1 still
     produced 5 concurrent chunk-download threads) and a regression test
     after (`tests/test_apply_ops_section1i.py`, 4/4 — confirmed to
     fail against the pre-fix code, confirmed to pass against the fix).
     See `CHANGES_v25.8F.md` for the full account, including three
     stale comments corrected in the same pass. **Inbound now genuinely
     has a real concurrency ceiling at both the file and chunk level —
     the claim v25.8C/v25.8E made prematurely.**
3. ✅ **DONE (v25.8D)** — **Section 1G**: wired `resize_download_pool()`
   into `throttle_monitor.py`'s tick-end resize block, alongside the
   existing `resize_transfer_semaphore(get_gate4_limit())` and
   `resize_large_payload_semaphore(large_target)` calls — turning 1F's
   one-time `get_gate4_limit()` proxy into an ongoing per-tick resize.
   Per `CHANGES_v25.8C.md`'s note, `resize_download_pool` is imported
   *from* `apply_ops.py` into `throttle_monitor.py`, not the reverse —
   and, per `CHANGES_v25.8D.md`'s own design-decision note, that import
   is done lazily (function-local, inside `_run_tick()`) rather than at
   `throttle_monitor.py`'s module top level, so the one-way edge holds
   regardless of `sync_engine/__init__.py`'s import order.
4. ✅ **DONE (v25.8E)** — **Section 1H**: re-ran the existing 8-test
   protocol (`tests/test_throttle_monitor_section4b.py`, unchanged pass
   conditions) — 8/8 passed — and added the two new test categories:
   resize-under-load (`tests/test_phase1_resize_under_load.py`, 3/3 —
   real dispatch code driven under a real tick-loop resize on all three
   pools simultaneously) and download-baseline
   (`tests/test_phase1_download_baseline.py`, 3/3 — first-ever inbound
   throughput/concurrency numbers for `DOWNLOAD_POOL`). Full
   pre-existing regression suite re-run in full alongside these: zero
   regressions. Declared "Phase 1 complete" — **premature; see Section
   1I below.**
5. ✅ **DONE (v25.8F)** — **Section 1I**: closes the chunk-level gap
   Section 1F left open (see item 2's corrected sub-bullets above).
   **Phase 1 is now genuinely complete** — both the outbound and
   inbound dispatch gaps this roadmap opened with are closed, at both
   the file level and the chunk level, with a regression test proven to
   catch the specific failure mode that slipped through the first time.

### Phase 2 — Dedicated inbound Gate (follow-up, not yet scoped)
5. Once real data exists from Phase 1's download-side baseline, decide
   whether inbound needs its own AIMD instance and calibration, or whether
   proxying off admission's ceiling is good enough in practice.

### Phase 3 — Real hardware verification gaps
6. Get a 2nd/3rd device and run Tests #4–8.
7. Deliberately exercise 7C‑5 (induce a real failure on the tick
   immediately after a headroom probe).
8. Run one full combined 8-test end-to-end pass — never done as a single
   pass yet.

### Phase 4 — Build what's actually missing (currently zero code)
9. Design and build **Section 5D** — a real requeue/corrective action for
   a sustained throughput-floor breach.
10. Scope and build **Section 5E** — needs a design pass first; never
    defined precisely enough to implement.
11. Decide whether `GateSpec` / `GATE_TABLE` should replace the current
    hardcoded `Gate(...)` construction in `calibration.py`, or be deleted
    as dead code.

### Phase 5 — Fleet-layer completeness (from Part 2 above — smaller, independent of Phase 1)
12. **P2**: wire `compute_resume_delay()` into `throttle_monitor.py`'s tick
    loop at cooldown-expiry detection.
13. **P1**: replace `DEFAULT_QUOTA_TOKENS_MAX` / `DEFAULT_QUOTA_REFILL_RATE`
    with Drive's real documented quota.
14. **P3 / P4**: decide how `run_startup_calibration()` should get a real
    `project` and a real `largest_expected_file_mb` at its `state.py:313`
    call site — this needs a design decision (calibration currently runs
    before any project-specific sync session is necessarily known), not
    just a one-line argument change.

### Phase 6 — Documentation hygiene
15. Done this pass for `sync_engine/` module comments (Part 1 above).
    Re-check after Phase 1–5 land, since new code will need new comments
    that could themselves go stale the same way.

---

*Phase 1 is complete — Sections 1A–1D landed in v25.8A
(`CHANGES_v25.8A.md`), Section 1E landed in v25.8B (`CHANGES_v25.8B.md`),
Section 1F landed in v25.8C (`CHANGES_v25.8C.md`) but only closed half
of the inbound gap, Section 1G landed in v25.8D (`CHANGES_v25.8D.md`),
Section 1H — re-run + extend the 8-test protocol (resize-under-load,
download-baseline) — landed in v25.8E (`CHANGES_v25.8E.md`) and
prematurely declared Phase 1 complete, and Section 1I — the correction
that closes the chunk-level half of the inbound gap 1F left open —
landed in v25.8F (`CHANGES_v25.8F.md`). **Phase 1 is now genuinely
complete as of v25.8F.** Next up: Phase 2, Step 5 (dedicated inbound
Gate decision) and Phase 3 (real hardware verification gaps).*
