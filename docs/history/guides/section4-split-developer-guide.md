> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

MPSAS — Section 4 Developer Guide (Split Edition)

*Integration, Testing & Rollout — broken into three
Claude-free-tier-sized work sessions*

Companion to MPSAS_Dynamic_MultiGate_Developer_Guide.docx (original
Sections 1–3, already shipped as v25.1–v25.3) and
sync_engine_developer_guide.docx (the L0–L4 layering rule). This guide
replaces the original Section 4 with three independently workable
sub-sections — same content, regrouped so each one fits comfortably in a
single Claude Free session (small file list, one clear goal, no
carry-over context needed from a sub-section you haven't done yet).

Why Section 4 needed splitting

Sections 1–3 each shipped in one chat as one dev cycle (v25.1, v25.2,
v25.3) — each is a single concern (gate contract / calibration / fleet
coordination) touching one layer. The original Section 4 bundled five
different concerns — wiring, a new safety feature, an 8-test protocol, a
logging spec, and a phased rollout plan — across three layers (L2–L4) in
one go. That's roughly 30% more content than the largest of Sections
1–3, with almost 3× the reference-table rows, which is what made it too
large for one free-tier session.

| **\#** | **Sub-section**             | **Target release** | **Covers (original guide §)** | **Files to have open**                                                                                                                    |
|--------|-----------------------------|--------------------|-------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| 4A     | Integration & Safety Net    | v25.4              | 4.1, 4.2, 4.3                 | config.py, transfer.py, sync_ops.py, apply_ops.py, state.py, gate.py, fleet_client.py, janitor.py & reconciliation.py (pattern reference) |
| 4B     | Testing & Logging           | v25.5              | 4.4, 4.5                      | throttle_monitor.py (from 4A), transfer.py, sync_ops.py, debug_logger.py                                                                  |
| 4C     | Rollout & Caution Reference | v25.6              | 4.6, 4.7                      | none new — VERSION, most recent CHANGES_v25.x.md                                                                                          |

Work these in order — 4B tests the code 4A writes, and 4C only makes
sense once 4A/4B exist. Do not open a sub-section's files until the
previous one has shipped (matching how v25.1 → v25.2 → v25.3 were done).

Section 4A — Integration & Safety Net

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 4A — Integration &amp; Safety Net</strong></p>
<p><strong>Work on this section alone.</strong> Files to have open:
config.py, transfer.py, sync_ops.py, apply_ops.py, state.py, gate.py,
fleet_client.py, janitor.py and reconciliation.py (as pattern
references).</p>
<p><strong>Goal of this section:</strong> Build throttle_monitor.py,
wire Gate 4's derived value into the real thread pool, and add the
throughput-floor safety net. This is the only sub-section that writes
new runtime logic — 4B and 4C build on top of it without changing it
further.</p></td>
</tr>
</tbody>
</table>

4A.1 Where the monitor loop lives

A new L4 module, throttle_monitor.py, alongside janitor.py and
reconciliation.py — it is a periodic background thread in exactly the
same category as those two, so it follows the same layer rule (L4, may
import L0–L3, nothing above it may import it). It owns the per-tick
evaluate() calls for Gates 0–2, the Gate 4 derivation, and the
fleet-lease check from Section 3.

| **Existing L4 file** | **Pattern this module follows**                                                                                                                     |
|----------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------|
| janitor.py           | Periodic maintenance pass — throttle_monitor.py is a periodic re-evaluation pass, same cadence style                                                |
| reconciliation.py    | Periodic ground-truth check independent of events — throttle_monitor.py periodically re-checks resource ground truth independent of transfer events |

4A.2 What changes in transfer.py / sync_ops.py

- Replace the static DYNAMIC_MAX_LANES import in transfer.py with a live
  read of throttle_monitor.get_gate4_limit(), used to size
  TRANSFER_SEMAPHORE / the executor.

- sync_ops.py and apply_ops.py report per-chunk success/failure and
  latency back into the relevant gate's window (Gate 0/1/2) via a small
  reporting call after each chunk — this is the only new coupling these
  files need.

- No change to the one-way sync_ops/apply_ops rule (Golden Rule 3 in
  sync_engine_developer_guide.docx) — gate reporting is a
  one-directional call into throttle_monitor, not a cross-call between
  sync_ops and apply_ops.

4A.3 Fleet-wide throughput floor (protects the 9,000–11,000 files/hour
baseline)

ROLLING_THROUGHPUT_WINDOW_TICKS = 6 \# e.g. 6 ticks \* 5s = 30s rolling
window

BASELINE_FILES_PER_HOUR = 9000 \# conservative edge of the known-good
range

SUSTAINED_BREACH_TICKS = 3 \# must breach 3 consecutive ticks, not 1

def check_throughput_floor(rolling_fph, breach_counter):

breach_counter = breach_counter + 1 if rolling_fph \<
BASELINE_FILES_PER_HOUR else 0

triggered = breach_counter \>= SUSTAINED_BREACH_TICKS

if triggered:

log.warning(f'\[FleetMonitor\] sustained throughput breach: '

f'{rolling_fph:.0f} files/hr \< {BASELINE_FILES_PER_HOUR} for
{breach_counter} ticks')

return triggered, breach_counter

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Track two separate baselines, not one blended
number</strong></p>
<p>BASELINE_FILES_PER_HOUR only applies to the small-file burst
workload. The huge-payload workload needs its own MB/s baseline
(BASELINE_MBPS_LARGE) — pick which one applies from the current
workload's average chunk-to-file ratio, or normal file-size variance
will trip false positives constantly.</p></td>
</tr>
</tbody>
</table>

*End of 4A. Deliverable: throttle_monitor.py exists and is wired in,
behind whatever flag/branch keeps it inert until 4B has verified it (see
v25.1–v25.3's own "zero behavior change by default" pattern — 4A should
follow the same discipline: land the code, don't flip it on for real
traffic until it's tested).*

Section 4B — Testing & Logging

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 4B — Testing &amp; Logging</strong></p>
<p><strong>Work on this section alone.</strong> Files to have open:
throttle_monitor.py, transfer.py, sync_ops.py, debug_logger.py (plus
tests/test_gate_section2.py and tests/test_fleet_section3.py as pattern
references for how prior sections wrote their test suites).</p>
<p><strong>Goal of this section:</strong> Run the 8-test protocol
against 4A's code on real hardware, and add the logging standard so
future breaches/decreases are debuggable without re-instrumenting
later.</p></td>
</tr>
</tbody>
</table>

4B.1 Testing protocol — all 8 required before this ships

Log every run's full metrics (throughput, success rate, accuracy,
per-gate limit history) to file for later comparison — this is what
turns "we think it's better" into "we can prove it's better." These 8
should become a permanent regression suite, not a one-time check.

| **\#** | **Test**                                                  | **Passes if**                                                                     |
|--------|-----------------------------------------------------------|-----------------------------------------------------------------------------------|
| 1      | Small-file burst (existing baseline test)                 | ≥ 9,000 files/hour on reference hardware, trending toward/above 11,000            |
| 2      | Huge single-payload                                       | Sustains measured baseline MB/s, no regression                                    |
| 3      | Mixed workload (small burst + one huge file concurrently) | Gate 0/3 don't starve the huge transfer; Gate 1/2 don't starve the burst          |
| 4      | Low-spec device                                           | Floor guarantees forward progress — no gate collapses to zero, no permanent stall |
| 5      | High-spec device                                          | No artificial ceiling holds it below hardware capability                          |
| 6      | Fleet thundering-herd (N servers start together)          | Token bucket prevents a joint quota breach                                        |
| 7      | Fault injection (kill a server mid-lease)                 | Stale-lease expiry reclaims tokens within 2×MONITOR_TICK_INTERVAL                 |
| 8      | Clock skew (offset one device's clock)                    | Cooldown logic unaffected (server-timestamp based)                                |

4B.2 Debug logging standard

Follows the existing debug_logger convention already used across
sync_engine (log.debug / log.info / log.warning).

- Calibration (once at startup, INFO): full baseline values for every
  gate.

- Every gate evaluate() call (DEBUG): old limit, new limit, reason,
  window stats that drove it.

- Every decrease (WARNING, not DEBUG) — must be visible without verbose
  logging on; this is the first thing a future developer greps for.

- Fleet token lease/grant (DEBUG): requested vs granted, remaining pool.

- Global cooldown broadcast/receipt (WARNING): which device triggered
  it, why, duration.

- Throughput floor breach (WARNING): rolling value vs baseline, breach
  counter.

- Stale lease reclaim (INFO): which device's lease was reclaimed, how
  many tokens.

Rule of thumb: INFO for one-time/steady-state facts, WARNING for
anything representing the system protecting itself, DEBUG for per-tick
mechanics. Don't log per-tick evaluations at INFO — it floods the log
and buries the WARNING lines that matter.

*End of 4B. Deliverable: a signed-off 8/8 test log plus logging in place
— this is the evidence 4C's rollout gates (step 4 and step 5) point back
to.*

Section 4C — Rollout & Caution Reference

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 4C — Rollout &amp; Caution Reference</strong></p>
<p><strong>Work on this section alone.</strong> No new files. Have
VERSION and the most recent CHANGES_v25.x.md open for the
version-bump/changelog convention used by v25.1–v25.3.</p>
<p><strong>Goal of this section:</strong> Ship 4A/4B's code in the gated
phases below, and leave a single consolidated caution list for anyone
touching this system later — this is a documentation/process pass, not a
code-writing one.</p></td>
</tr>
</tbody>
</table>

4C.1 Rollout plan

| **Step** | **What**                                                                                   | **Gate to proceed**                                                                                                                       |
|----------|--------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| 1        | Instrumentation only — calibration + sensor logging, no behavior change                    | Baseline metrics correctly captured on real hardware                                                                                      |
| 2        | Implement Gate class, unit test AIMD math in isolation (mock sensors)                      | Windowed increase/decrease logic matches 2.5 exactly                                                                                      |
| 3        | Wire Gates 0–3 via throttle_monitor.py; replace DYNAMIC_MAX_LANES in transfer.py           | Runs without error on dev hardware                                                                                                        |
| 4        | Run single-device tests 1–5 on ≥2 different hardware specs                                 | All 5 pass before proceeding                                                                                                              |
| 5        | Add Fleet Coordination Layer behind a feature flag; run fleet tests 6–8 with 2–3 instances | All 3 pass before enabling by default                                                                                                     |
| 6        | Enable throughput-floor enforcement (4A.3) last                                            | Should rarely trigger once tuned; if it triggers constantly, something upstream is miscalibrated — investigate before disabling the check |
| 7        | Ship with debug logging (4B.2) in place from day one                                       | Never add logging retroactively after an incident — by then the data is already gone                                                      |

*Steps 1–2 were already delivered in v25.1/v25.2 (gate contract,
calibration). Step 3 is 4A. Steps 4–5 are 4B's test protocol. Steps 6–7
are what 4C actually ships.*

4C.2 Full caution list (all sections, gathered here for quick reference)

- No hand-picked performance ceiling, ever — tighten the safety-ceiling
  formula or the window rule instead (guide 1.5, 2.3).

- No absolute AIMD steps — every increase/decrease is relative to the
  device's own calibrated baseline (2.4).

- No single-sample decisions — every decrease requires the windowed,
  multi-signal check (2.5).

- No bypassing the fleet lease from a local gate — Gate 4 is always
  min(local, fleet_lease) (3.3).

- No local device time for shared Firebase flags — server timestamps
  only (3.4).

- Don't treat the 9,000–11,000 files/hour baseline as a one-time target
  — it's a live floor, checked every tick (4A.3).

- Don't calibrate while fleet-wide cooldown is active — numbers taken
  under contention under-provision the device until next restart (2.4).

- Don't blend the small-file baseline and the huge-payload baseline into
  one number — track them separately (4A.3).

- When in doubt, decrease is always the safe direction; increase is the
  risky one — keep that asymmetry in any future refactor (1.2).

*End of guide. Keep Sections 1 (safety-ceiling/floor formulas) and 3.2
(Firebase schema) as the source of truth for tuning — update this
document, not just code comments, any time a formula changes.*
