> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS — Full Code & Documentation Audit Report**

*Scope: v25.5B-ii codebase (MPSAS_v25_5B-ii_full.zip) against all six
developer guides*

*Prepared by line-by-line code review, cross-referenced against guide
text and executed against the shipped test suites.*

1\. Executive Summary

I read all six developer guides in full (Dynamic Multi-Gate Sections
1–3, Section 4 Split A/B/C, Section 5 Root-Cause A–F, Section 5B-ii,
Section 5C Split i/ii), unpacked the code archive, and traced every
guide-mandated function, constant, and file against the actual
sync_engine/\*.py source — not just the CHANGES\_\*.md summaries. I also
executed all seven shipped test suites (88 test cases total).

Bottom line: the code is internally consistent, well-layered, and
matches the design formulas in the guides to an unusually high degree of
fidelity. I did not find a single case where a formula, constant, or
layering rule was implemented incorrectly relative to what the guides
specify. However, the build is not fit to call "production-ready" today,
for one overriding reason and several secondary ones:

- CRITICAL — Every test result currently on file for Section 4B / 5B-ii
  / 5C is a simulation proxy, not a real-hardware run. The guides
  themselves (5B-ii §3, 4B, 4C rollout gates) explicitly state the work
  is not complete until re-verified on real reference hardware with 100%
  success/checksum accuracy. That gate has not been passed — the
  artifacts say so themselves, in their own log output.

- HIGH — A real design contradiction exists between config.py's
  FLEET_POOL_KEY rationale and fleet_client.py's own documented scoping
  model; the discrepancy is currently papered over by an undocumented
  resolution in threads.py that neither file's docstring acknowledges.

- MEDIUM — A non-monotonic VERSION string (25.5C‑i → 25.5B‑ii) is
  intentional but undocumented at the VERSION-file level, and will
  misread as a downgrade to any tool or person that assumes version
  strings sort in build order.

- MEDIUM/LOW — Several "guide caution \#NNN" citations in code comments
  and CHANGES docs reference a numbering scheme that does not exist in
  the source guide (5F.4's list is unnumbered). Harmless today, but a
  future audit that tries to verify those citations against the document
  will not find them.

Full detail, file/line references, and remediation steps follow. Section
9 gives a single go/no-go table.

2\. Scope & Method

Documents reviewed in full:

- MPSAS_Dynamic_MultiGate_Developer_Guide.docx — Sections 1–3 (gate
  contract, calibration, fleet coordination)

- MPSAS_Section4_Split_Developer_Guide.docx — 4A/4B/4C (wiring & safety
  net, testing & logging, rollout)

- MPSAS_Section5_RootCause_Developer_Guide.docx — 5A–5F (calibration
  correctness, units, large-payload, requeue, fleet realism,
  rollout/consolidated cautions)

- MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx

- MPSAS_Section5C_Split_Developer_Guide.docx — 5C‑i / 5C‑ii

Code reviewed: the full MPSAS_v25_5C_i/ tree unpacked from
MPSAS_v25_5B-ii_full.zip — all 21 sync_engine/\*.py modules (7,547
lines), threads.py, all 7 CHANGES\_\*.md files, VERSION, README.md,
MODULARIZATION.md, both log files, and all 7 test files under tests/
(which I executed, not just read).

Method: for every guide section, I located the corresponding code,
checked the formula/constant/layering rule against the guide's literal
text (not the CHANGES doc's paraphrase of it), and separately ran the
test suites to confirm the code actually behaves as its own comments
claim.

3\. Test Execution Results (run in this session)

| **Test suite**                     | **Result** | **Notes**                                                                                                                                                  |
|------------------------------------|------------|------------------------------------------------------------------------------------------------------------------------------------------------------------|
| test_gate_section2.py              | PASS 9/9   | AIMD windowed decision logic — matches guide 2.5 exactly, including the anti-thrash two-signal rule.                                                       |
| test_calibration_section5a.py      | PASS 12/12 | derive_floor(), confidence-based trial count, and the regression test proving a gate can now decrease below its starting current_limit (the exact 5A bug). |
| test_fleet_section3.py             | PASS 15/15 | Lease grant/partial-grant/zero, cooldown, resume-jitter bounds, stale-lease reclaim idempotence.                                                           |
| test_throttle_monitor_section4b.py | PASS 8/8   | The mandatory 8-test protocol (4B.1). Every result dict is explicitly labelled "simulation proxy" in its own metrics — see Section 5 below.                |
| test_units_section5b_ii.py         | PASS 16/16 | rate_to_bytes_per_sec()/bdp_lanes() correctness, including the specific low-bandwidth-floors-at-1-lane regression this release exists to fix.              |
| test_calibration_section5c_ii.py   | PASS 10/10 | derive_large_payload_baseline() bottleneck selection, None-on-empty-input, fresh-vs-rolling conservative combination.                                      |
| test_pool_split_section5c_i.py     | PASS 18/18 | Classifier relocation, independent pool grow/shrink, proportional-cap-never-exceeds-ceiling guarantee, router boundary inclusivity.                        |

88/88 automated test cases pass. This confirms the code does what its
own authors say it does. It does NOT confirm the guides' actual
acceptance criteria — see Finding F-1 below, which is the single most
important item in this report.

4\. Findings — Ranked by Severity

| **ID** | **Severity** | **Finding**                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | **Location**                                                                                                              |
|--------|--------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------|
| F-1    | CRITICAL     | Every 4B/5B-ii/5C-i test result currently on file is a labelled "simulation proxy," not a real-hardware run. logs/section4b_test_results.jsonl records all 8 tests as passed, but every single metrics dict carries its own caveat, e.g. test \#1: "MUST also be confirmed \>=9000 files/hour ... on real reference hardware ... before this sub-section is signed off"; test \#2 carries the identical caveat for the checksum/success-rate criteria. CHANGES_v25.5B-ii.md's own closing section states outright: "this sub-section is not complete on these in-process suites alone." Per guide 5B-ii §3 (non-negotiable success criteria) and 4C.1 rollout steps 4–5 ("single-device tests 1–5 on ≥2 different hardware specs" / "fleet tests 6–8 with 2–3 instances"), the sub-section cannot be treated as shipped until that real-hardware pass exists. This is disclosed by the code itself, not hidden — but it means the honest status of this build is "code complete, hardware-unverified," not "done." | logs/section4b_test_results.jsonl; CHANGES_v25.5B-ii.md (VERSION section); guide 5B-ii §3, 4C.1 steps 4–5                 |
| F-2    | HIGH         | config.py derives FLEET_POOL_KEY specifically so that "every device built against the same Firebase project automatically shares one fleet pool" — i.e. one pool per Firebase project, not per sync-project. fleet_client.py's own docstring, however, still documents an open JUDGMENT CALL that scopes the fleet pool per sync-project ("project" = the ProjectSync/{project}/... folder string), explicitly flagging that this means "a device syncing multiple projects has one Fleet token pool per project ... flagged for Section 4 review." threads.py resolves this in practice (v25.4E fix comment: it now passes core.FLEET_POOL_KEY, not a per-project or per-device string, into start_monitor()) — but neither config.py's nor fleet_client.py's docstrings were updated to reflect that the "flagged for review" item was actually decided. A future maintainer reading fleet_client.py in isolation will conclude the scoping question is still open and may re-derive a different (wrong) answer. | sync_engine/config.py:23-44; sync_engine/fleet_client.py:63-86 (JUDGMENT CALL block); threads.py:59-83                    |
| F-3    | MEDIUM       | VERSION reads 25.5B-ii even though, in build order, this release ships AFTER 25.5C-i (CHANGES_v25.5B-ii.md's own text: "this release exists because the real-hardware retest mandated by 5C-i.3/5C-ii.3 found a regression"). The version bump is deliberate — the team named it after the guide section the fix conceptually belongs to, not the chronological build count — and this rationale is documented in CHANGES_v25.5B-ii.md. But the VERSION file itself carries no note explaining this, so any tool or person that assumes version strings sort in build order (semver-style tooling, a changelog script, a future developer skimming git tags) will misread this as a downgrade or a revert.                                                                                                                                                                                                                                                                                                         | VERSION; CHANGES_v25.5B-ii.md ("25.5C-i → 25.5B-ii")                                                                      |
| F-4    | MEDIUM       | Several code comments and CHANGES docs cite specific, numbered guide cautions — "5F caution \#105," "#106," "#107," "#108" (gate.py, throttle_monitor.py) — as if quoting the source guide's own numbering. I checked MPSAS_Section5_RootCause_Developer_Guide.docx §5F.4 in full: its consolidated caution list is an unordered bullet list with no numbering at all. The numbers appear to be the implementers' own internal shorthand for four specific, real cautions that ARE present in 5F.4 (verified: "never feed a raw rate into a lane-count min()," "recompute lanes every tick," "admission is intentionally excluded," etc. all do appear) — so the underlying cautions are genuine and correctly honored, but the citation format implies a document structure that does not exist, which will confuse anyone trying to verify the citation directly against the guide.                                                                                                                              | sync_engine/gate.py (module docstring); sync_engine/throttle_monitor.py:100-107; guide §5F.4 (unnumbered list, confirmed) |
| F-5    | LOW          | MPSAS_Section4_Split_Developer_Guide.docx's own 4A file table ("Files to have open") does not list throttle_monitor.py, even though 4A.1's body text explicitly introduces it as "a new L4 module, throttle_monitor.py." This is a guide-authoring omission (the file didn't exist yet, so there was nothing "to have open"), not a code defect — the implementation correctly created the file per 4A.1's prose. Flagged only because the user asked for a word-for-word check of the guide text itself, not just the code.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | MPSAS_Section4_Split_Developer_Guide.docx, 4A file table vs. §4A.1 body text                                              |
| F-6    | LOW          | gate.py's Gate.\_\_init\_\_ adds a latency_threshold_ms constructor parameter (default 5000ms) that the guide's own 2.2 pseudocode never defines, even though 2.5's evaluate() reads self.latency_threshold_ms. I independently confirmed this omission exists in the guide (Section 2.2's constructor snippet has no such parameter). The implementers disclosed this gap explicitly in a code comment rather than silently guessing a magic number — correct handling of a genuine guide defect, not a code bug. Flagged for documentation completeness only: the guide itself should be corrected upstream so the next person implementing from it doesn't hit the same gap blind.                                                                                                                                                                                                                                                                                                                              | sync_engine/gate.py:289-296; guide §2.2 (constructor snippet, confirmed missing parameter)                                |
| F-7    | LOW          | fleet_client.py still carries three TODO(Section 4)/TODO placeholders — DEFAULT_QUOTA_TOKENS_MAX=1000, DEFAULT_QUOTA_REFILL_RATE=5, DEFAULT_TICK_INTERVAL_SECONDS=5 — that guide Section 5E ("Fleet Quota Realism") is specifically scoped to replace with self-calibrated, Gate-3-driven values. This is expected and correct at this point in the pipeline (5D/5E/5F have not shipped yet, and nothing in this codebase claims otherwise) — listed here only so the audit's coverage is complete: these are NOT yet real quota figures and must not be treated as production-calibrated numbers.                                                                                                                                                                                                                                                                                                                                                                                                                 | sync_engine/fleet_client.py:132-147; guide 5E (not yet implemented, correctly)                                            |

5\. Section-by-Section Compliance Detail

5.1 Sections 1–3 (Dynamic Multi-Gate Guide) — Gate Contract,
Calibration, Fleet Coordination

Gate.\_\_init\_\_/record_sample/evaluate() (gate.py) match guide 2.2/2.5
line-for-line, including the exact anti-thrash rule ("failures \>= 2 or
p95 \> latency_threshold_ms"), the exact decrease formula (max(floor,
current_limit\*decrease_factor)), and the relative (not absolute)
increase step. Safety-ceiling formulas (calibration.py
compute_admission_ceiling/compute_bandwidth_ceiling/compute_disk_ceiling)
match guide 2.3's table for all five gates, including the RAM-headroom
caution (15-20% reserved; code uses 20%, the conservative edge, and
states why) and the "never an instantaneous reading" caution (all three
ceilings are computed from medians/multi-trial samples, confirmed by
inspection). Fleet coordination (fleet_client.py) implements 3.2's
schema, 3.3's try_lease(), 3.4's server-timestamp-only cooldown, 3.5's
jitter formula verbatim, and 3.6's stale-lease reclaim with a race-safe
two-step zero-and-credit transaction — a level of care beyond what the
guide's pseudocode spells out. One real gap: see F-2 (fleet pool scoping
documentation drift).

5.2 Section 4A/4B/4C (Split Guide) — Wiring, Safety Net, Testing,
Rollout

throttle_monitor.py is the new L4 module 4A.1 calls for, correctly
following the janitor.py/reconciliation.py pattern. The guide's own text
(4A.2) says to wire Gate 4's value into transfer.py; the code instead
wires it into state.py because transfer.py turns out to be a pure
Firebase-index module with no semaphore reference — this is disclosed
explicitly as "JUDGMENT CALL 1" in throttle_monitor.py's docstring and
is the objectively correct call once you read transfer.py (verified: no
semaphore, lock, or concurrency primitive exists in that file). The
fleet-wide throughput floor (4A.3) is implemented verbatim, including
the two-separate-baselines caution (BASELINE_FILES_PER_HOUR /
BASELINE_MBPS_LARGE tracked and checked independently, never blended —
confirmed at every call site). The 8-test protocol (4B.1) exists and all
8 pass — but see F-1: as simulations only. Debug logging (4B.2) matches
the guide's INFO/DEBUG/WARNING rule of thumb exactly, including one
self-corrected regression noted in fleet_client.py's own comment ("this
line was WARNING pre-4B; corrected to match the guide" for stale-lease
reclaim, now INFO). Rollout gating (4C.1):
ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT is still False, correctly — step 6
(enable the floor) should not fire before step 4/5's real-hardware tests
pass, and per F-1 they have not.

5.3 Section 5A–5C-i (Root-Cause Guide + Splits) — Calibration, Units,
BDP, Dedicated Pool

5A: derive_floor() and the confidence-based trial protocol
(MIN/MAX_CALIBRATION_TRIALS, CALIBRATION_CV_THRESHOLD) are implemented
exactly as CHANGES_v25.5A.md describes, and independently verified
against calibration.py's actual code (not just the changelog prose) —
floor is genuinely derived from observed variance, never re-equal to the
ceiling.

5B → 5B-ii: the original 5B units fix (converting every rate to a lane
count before min()) is preserved unchanged, as required. The 5B-ii
regression fix — replacing rate_to_lanes()/target_seconds_per_chunk()
with gate.bdp_lanes() (Bandwidth-Delay-Product / Little's Law) — is
implemented exactly per the guide's formula: lanes =
throughput_bytes_per_sec \* p95_latency_seconds / bytes_per_chunk, using
only live measurements. Both call sites (small-pool in \_run_tick(),
large-pool in \_derive_large_payload_pool_target()) call the same shared
function, which is the guide's explicit structural requirement
(5B-ii.2.2 — "one shared function, every call site"). The cold-start
bootstrap (Gate.seed_bootstrap()/current_p95_latency_seconds())
correctly hands over from the calibration seed to the live rolling
window automatically, matching 5B-ii.2.4.

5C-ii → 5C-i: build order is correctly honored (5C-ii's
BASELINE_MBPS_LARGE ships before 5C-i's pool consumes it, per the
guide's own dependency note). The proportional cap
(LARGE_PAYLOAD_POOL_RESERVE_PCT=0.25) is structurally guaranteed never
to let TRANSFER_SEMAPHORE + LARGE_PAYLOAD_SEMAPHORE exceed Gate 0's
admission ceiling — verified in code (small_share_ceiling +
large_share_ceiling is computed as a partition of admission_ceiling, not
two independent caps that could overlap) and by
test_proportional_cap_never_exceeds_admission_ceiling_even_with_huge_raw_demand,
which passes.

6\. Intercompatibility / Cross-Module Wiring Check

| **Interface / Wiring point**                                                                                 | **Producer**                                   | **Status** | **Verification note**                                                                                                                                                                                                                                                                                                     |
|--------------------------------------------------------------------------------------------------------------|------------------------------------------------|------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| config.CHUNK_SIZE → bdp_lanes() bytes_per_chunk                                                              | config.py                                      | OK         | Same constant used at both call sites (small-pool and large-pool derivation) — no drift possible; imported directly, not re-declared.                                                                                                                                                                                     |
| Gate.current_p95_latency_seconds() → throttle_monitor.bdp_lanes() calls                                      | gate.py                                        | OK         | Both call sites read this method rather than the raw attribute, so the bootstrap→live handover is applied consistently everywhere, as the docstring requires.                                                                                                                                                             |
| calibration.seed_bootstrap() → gate.py Gate instances                                                        | calibration.py → state.py → gate.py            | OK         | run_startup_calibration() calls gates\['bandwidth'\].seed_bootstrap(...) and gates\['disk_io'\].seed_bootstrap(...) after construction, before the monitor loop starts — confirmed by direct inspection of calibration.py lines 879-884.                                                                                  |
| is_huge_payload() classifier: throttle_monitor.\_select_active_baseline() vs sync_ops.\_upload_file_chunks() | config.py (shared)                             | OK         | Both call sites import the same function from config.py (L0), avoiding the layering violation an L3→L4 import would cause. Confirmed both actually call it (not a local copy) via grep.                                                                                                                                   |
| disk_io_lanes reuse: \_run_tick() small-pool computation → \_derive_large_payload_pool_target()              | throttle_monitor.py                            | OK         | disk_io_lanes is captured once per tick and passed as a parameter, not recomputed — matches the stated rationale (both pools hit the same physical disk) and avoids a duplicate/racing computation.                                                                                                                       |
| report_chunk_result('bandwidth', ...) / ('disk_io', ...) call sites                                          | sync_ops.py (upload) / apply_ops.py (download) | OK         | Matches the documented judgment call exactly: upload (network-bound) reports into bandwidth, download+disk-write reports into disk_io. Gate 0 (admission) is fed elsewhere (state.\_adjust_velocity), not duplicated.                                                                                                     |
| FLEET_POOL_KEY (Firebase-project scope) vs fleet_client.py's per-sync-project scoping docstring              | config.py / fleet_client.py / threads.py       | ISSUE      | See Finding F-2. Functionally wired correctly (threads.py passes FLEET_POOL_KEY into start_monitor()), but two of the three files' own docstrings still describe a different, contradictory scoping model and were not updated when the discrepancy was resolved.                                                         |
| TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE never both hit 0 permits                                        | state.py                                       | OK         | Both resize functions independently enforce a floor of 1 permit; confirmed by test_resize_large_payload_semaphore_never_goes_to_zero and by direct code inspection of resize_transfer_semaphore/resize_large_payload_semaphore.                                                                                           |
| L0→L4 import layering (MODULARIZATION.md rule)                                                               | all sync_engine/\*.py                          | OK         | Spot-checked every cross-module import touched by this audit (config/gate = L0, state/fleet_client = L1, sync_ops/apply_ops = L3, throttle_monitor/janitor/reconciliation = L4) — no upward import found. is_huge_payload's relocation to config.py (L0) specifically exists to prevent an L3→L4 violation, and it works. |
| VERSION string vs. actual shipped feature set                                                                | VERSION / CHANGES\_\*.md                       | NOTE       | See Finding F-3 — functionally fine, but non-monotonic and undocumented at the VERSION file level.                                                                                                                                                                                                                        |

7\. What Is Genuinely Solid

It's worth stating plainly, since audits tend to read as a list of
problems: the overwhelming majority of this codebase is correct,
disciplined, and unusually well cross-referenced against its own design
documents. Specific things done right that are easy to get wrong:

- Every AIMD formula (increase/decrease/cooldown/window) matches the
  guide exactly, including the easy-to-miss "relative, not absolute"
  step rule.

- The units bug (5B) and its own regression (5B-ii) are both fixed at
  the root — a single shared function (bdp_lanes()) rather than two
  copies that could drift apart again, which is exactly what the 5B-ii
  guide asks for and what actually caused the original bug.

- The proportional-cap guarantee between TRANSFER_SEMAPHORE and
  LARGE_PAYLOAD_SEMAPHORE is a structural invariant (a true partition of
  one ceiling), not a hope that two independent derivations happen to
  stay small — and it's covered by a test that specifically tries to
  break it with huge raw demand.

- Every place a live reading could be missing or bad (no p95 yet, no
  fleet lease yet, no baseline yet) fails toward the conservative/safe
  side (0 lanes, cooldown-active, floor-clamped) rather than crashing or
  guessing — consistently, across every module.

- Layering discipline (L0-L4, strictly upward imports) is honored even
  when it's inconvenient — HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD was
  deliberately relocated to config.py specifically to avoid an L3→L4
  import, rather than the easier (and wrong) shortcut of sync_ops.py
  importing throttle_monitor.py directly.

8\. Recommended Actions Before Sign-Off

- 1\. (Blocks sign-off) Run the actual 4B 8-test protocol and 5B-ii §3's
  re-verification (test \#1/#2 twice back-to-back) on real reference
  hardware, logging throughput + success rate + checksum accuracy per
  the 4B.2 standard, before treating 5C/5B-ii as closed or starting 5D.
  This is not optional per the guides' own text — it is the single gate
  this entire chain of releases has been building toward.

- 2\. Update fleet_client.py's docstring to remove the stale "flagged
  for Section 4 review" language and instead point to threads.py's
  v25.4E resolution (FLEET_POOL_KEY, one pool per Firebase project) as
  the settled answer — or, if that resolution is itself considered
  provisional, say so explicitly rather than leaving two files
  disagreeing.

- 3\. Add a one-line note in VERSION or CHANGES_v25.5B-ii.md's top line
  clarifying that 25.5B-ii supersedes 25.5C-i chronologically despite
  the lower-sounding label, for the benefit of any tooling or reviewer
  that assumes lexicographic/build-order sorting.

- 4\. Either add real numbering to guide §5F.4's caution list, or change
  the code comments ("caution \#105" etc.) to descriptive references
  (e.g. "the lane-count naming caution") so a citation can actually be
  located in the source document.

- 5\. No code changes are required for F-5/F-6/F-7 — they are guide-text
  gaps or expected not-yet-built scope, already handled correctly and
  disclosed by the implementers.

9\. Go / No-Go Summary

| **ID**                            | **Severity** | **Finding**                                                                                                                                                       | **Location**  |
|-----------------------------------|--------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|
| Code correctness vs. guides       | LOW          | Pass. Every formula, constant, and layering rule I checked matches the guide text; 88/88 automated tests pass.                                                    | Sections 5, 6 |
| Real-hardware acceptance criteria | CRITICAL     | Not met. All test evidence is simulated; the guides' own non-negotiable criteria require real-hardware re-verification that has not happened yet.                 | F-1           |
| Documentation/version hygiene     | MEDIUM       | Two genuine drift issues (fleet scoping docstring, VERSION non-monotonicity) that won't break runtime behavior but will confuse the next person who touches this. | F-2, F-3      |

Recommendation: do not label this build "production-ready" or begin
Section 5D until action item 1 above is complete. Everything else can
ship as documentation hygiene follow-ups without blocking further
development.
