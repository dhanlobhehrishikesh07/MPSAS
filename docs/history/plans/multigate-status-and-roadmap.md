> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS — MultiGate Adaptive Throttling Engine**

**Current Status & Phased Completion Roadmap**

*Verified directly against source code (v25.7F) — not against comments
or prior changelogs.*

**Executive Summary**

MPSAS is a peer-to-peer Firebase/Drive sync engine. Every running
instance runs both directions at once — outbound (watcher → sync_ops.py)
and inbound (stream subscription → apply_ops.py) — for every project,
unconditionally.

The MultiGate system replaces one static DYNAMIC_MAX_LANES constant with
five gates (admission / bandwidth / disk_io / api_quota / concurrency),
built section-by-section across v25.1→v25.7. Sections 2–4 were
originally landed “inert by design” and later wired live by threads.py
calling start_monitor() unconditionally — but the code comments
describing this were never updated. This document reflects the current,
code-verified state after that documentation audit, and lays out exactly
what remains to fully finalize the engine.

**Bottom line:** the adaptive gating math (calibration + 3 AIMD gates +
fleet coordination) is live and correct. The dispatch layer that the
gates are supposed to control is not — outbound still spawns a raw OS
thread per file, and inbound has zero concurrency gate at all. That is
the single highest-priority remaining gap.

**1. Current Status — What's Live vs. What's Missing**

**1.1 Confirmed Live and Correct**

| **Item**                                                          | **Status** | **Note**                                             |
|-------------------------------------------------------------------|------------|------------------------------------------------------|
| Calibration + 3 real AIMD gates (admission, bandwidth, disk_io)   | **✓ LIVE** | Ticks every 5s via throttle_monitor.py               |
| start_monitor() runs by default on every server start             | **✓ LIVE** | threads.py:81, unconditional                         |
| 7A/7B small-pool fix (admission-led, bandwidth/disk_io veto-only) | **✓ LIVE** | \_derive_small_pool_target()                         |
| 5C-i large-payload pool + proportional cap                        | **✓ LIVE** |                                                      |
| Fleet lease / cooldown / heartbeat                                | **✓ LIVE** | FLEET_POOL_KEY correctly scoped per Firebase project |
| Inventory folder-creation race fix                                | **✓ LIVE** | Separate bug from dispatch gap; already closed       |
| sync_engine/ module comments match live behavior                  | **✓ LIVE** | 9 stale comments corrected this pass                 |

**1.2 Confirmed Broken or Missing — the Core Gap**

| **Item**                                                               | **Status**    | **Note**                                                                    |
|------------------------------------------------------------------------|---------------|-----------------------------------------------------------------------------|
| Outbound dispatch (sync_ops.py:85)                                     | **✗ MISSING** | Raw threading.Thread per file; gate checked too late (line 246)             |
| Inbound dispatch (apply_ops.py:256)                                    | **✗ MISSING** | Zero concurrency gate of any kind — fully unbounded                         |
| thread_registry.py                                                     | **✗ MISSING** | Does not exist — confirmed by grep                                          |
| sync_engine/worker_pool.py (ElasticWorkerPool)                         | **✗ MISSING** | Does not exist — confirmed by grep                                          |
| GateSpec / GATE_TABLE (gate.py)                                        | **✗ MISSING** | Declared, never consumed anywhere                                           |
| Section 5D — throughput-floor enforcement                              | **✗ MISSING** | ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT=False; flipping it does nothing but log |
| Section 5E — deeper fleet_client work                                  | **✗ MISSING** | Never scoped precisely enough to implement                                  |
| 7C-5 decrease-after-probe logic                                        | **● PENDING** | Code exists; never deliberately exercised on real hardware                  |
| Tests \#4–8 (thundering-herd, fault injection, clock skew, spec range) | **✗ MISSING** | Never run; need a 2nd/3rd real device                                       |

**1.3 Newly Surfaced This Pass — Small, Real, Now Flagged in Code**

| **Item**                                   | **Status**    | **Note**                                                                 |
|--------------------------------------------|---------------|--------------------------------------------------------------------------|
| Fleet quota defaults (fleet_client.py)     | **● PENDING** | 1000 tokens / 5 per sec — still guesses, not Drive's real quota          |
| compute_resume_delay()                     | **● PENDING** | Fully built + unit-tested, but zero call sites — dead code in production |
| Fleet-cooldown-aware calibration           | **● PENDING** | Wired but never triggered — state.py:313 never passes project            |
| largest_expected_file_mb calibration input | **● PENDING** | Still defaults to a 200MB guess, never overridden                        |

**2. Phased Roadmap to Full Completion**

Phases are ordered by priority and dependency. Do not reorder Phase 1 —
every later phase either depends on it or exists to verify it.

**PHASE 1 — Close the Concurrency-Dispatch Gap \[HIGHEST PRIORITY —
CORRECTNESS RISK\]**

This is the actual bug: thousands of real OS threads can spawn on both
directions of every sync before any gate limits them. Nothing else in
the roadmap matters if this isn't fixed first.

> **1. Build sync_engine/thread_registry.py** — the substrate everything
> else in this phase depends on
>
> **2. Build sync_engine/worker_pool.py (ElasticWorkerPool)** — replace
> TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE's raw thread-per-file
> spawns with persistent, resizable worker pools — outbound side first
>
> **3. Build the inbound download_pool** — on the same substrate — the
> more urgent half, since it's the only completely ungated path today;
> size initial value off get_gate4_limit() as a rough proxy
>
> **4. Re-run the existing 8-test protocol** — unchanged pass
> conditions, plus new resize-under-load and download-baseline tests

**PHASE 2 — Dedicated Inbound Gate \[FOLLOW-UP, NOT YET SCOPED\]**

> **5. Decide: proxy or a real Gate** — once real data exists from Phase
> 1's download-side baseline, decide whether inbound needs its own AIMD
> instance and calibration, or whether proxying off admission's ceiling
> is good enough in practice

**PHASE 3 — Real Hardware Verification Gaps**

> **6. Get a 2nd/3rd device** — run Tests \#4–8: low/high-spec, fleet
> thundering-herd, fault injection, clock skew
>
> **7. Deliberately exercise 7C-5** — induce a real failure on the tick
> immediately after a headroom probe — logic is believed correct but
> never actually tested
>
> **8. Run one full combined 8-test end-to-end pass** — per every
> checklist's own closing rule — never done yet as a single pass

**PHASE 4 — Build What's Actually Missing \[ZERO CODE TODAY\]**

> **9. Design and build Section 5D** — a real requeue/corrective action
> for a sustained throughput-floor breach
>
> **10. Scope and build Section 5E** — needs a design pass first — never
> defined precisely enough to implement
>
> **11. Resolve GateSpec / GATE_TABLE** — decide whether it should
> replace the hardcoded Gate(...) construction in calibration.py, or be
> deleted as dead code

**PHASE 5 — Fleet-Layer Loose Ends \[SMALL, INDEPENDENT OF PHASE 1\]**

> **12. Wire compute_resume_delay() in** — call it from
> throttle_monitor.py's tick loop at cooldown-expiry detection
>
> **13. Replace fleet quota placeholders** — DEFAULT_QUOTA_TOKENS_MAX /
> DEFAULT_QUOTA_REFILL_RATE with Drive's real documented quota
>
> **14. Fix calibration's missing context** — decide how
> run_startup_calibration() gets a real project and a real
> largest_expected_file_mb at its state.py:313 call site — needs a
> design decision, not a one-line change

**PHASE 6 — Documentation Hygiene \[ONGOING\]**

> **15. Re-check after Phases 1–5 land** — done for sync_engine/ as of
> this pass; new code from later phases will need comments that can go
> stale the same way — re-audit each time

**3. How to Move Through This Correctly**

- Do not skip to Phase 4 or 5 because they look easier. They are real
  but small; Phase 1 is the actual risk in production today.

- Within Phase 1, build in the stated order — thread_registry.py first,
  since worker_pool.py depends on it, and outbound before inbound so the
  pattern is proven once before the more urgent (currently
  fully-unbounded) inbound path reuses it.

- Re-run the full 8-test protocol after Phase 1, not just spot checks —
  the pass conditions are unchanged, but a dispatch-layer rewrite can
  silently break gate accounting even when throughput looks fine.

- Treat Phase 3's hardware tests as a hard blocker for Phase 4, item 9
  (Section 5D) — you cannot correctly design a corrective enforcement
  action for conditions you have never observed on real multi-device
  hardware.

- Keep documentation and code in the same commit going forward. This
  pass's core lesson: a comment that was true when written (“not called
  anywhere”) becomes actively misleading the moment the call site is
  added elsewhere, and nothing forces it to be revisited unless someone
  checks.

- Verify claims against code, not comments, at each phase boundary — the
  method used to produce this document — before marking any item LIVE.

***Next action: begin Phase 1, Step 1 — build
sync_engine/thread_registry.py.***
