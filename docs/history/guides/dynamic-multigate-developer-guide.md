> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

MPSAS — Dynamic Multi-Gate AIMD Throttling

*Developer Guide — Upgrade to the sync_engine core sync module*

Companion to sync_engine_developer_guide.docx (the 5-layer L0–L4 modular
architecture) and core_py_audit_report.docx (the legacy core.py this
modular version replaced). This guide covers ONE upgrade: replacing the
single static DYNAMIC_MAX_LANES constant with a fully dynamic,
environment-aware, multi-gate admission system, coordinated across all
MPSAS server instances sharing one Firebase project / Google Drive
quota.

How this guide is organized

Split into exactly 4 sections, each independently workable — upload only
the files listed at the top of a section when working on it, same
convention as sync_engine_developer_guide.docx Section 3 ("task → file
set").

| **\#** | **Section**                       | **Layer(s) touched** | **New/changed files**                                                                |
|--------|-----------------------------------|----------------------|--------------------------------------------------------------------------------------|
| 1      | Design Principles & Gate Contract | L0                   | config.py (new constants), a new gate.py module                                      |
| 2      | Per-Device Gates & Calibration    | L1                   | state.py (extends existing \_adjust_velocity/TRANSFER_SEMAPHORE), new calibration.py |
| 3      | Fleet Coordination Layer          | L1                   | firebase_client.py (extends \_fb_transaction), new fleet_client.py                   |
| 4      | Integration, Testing & Rollout    | L2–L4                | transfer.py, sync_ops.py, new throttle_monitor.py (L4, alongside janitor.py)         |

Non-negotiable success criteria (apply to every section)

| **Metric**                         | **Current baseline**    | **Requirement after upgrade**                                                        |
|------------------------------------|-------------------------|--------------------------------------------------------------------------------------|
| Small-file burst throughput        | 9,000–11,000 files/hour | Sustain or beat this on same hardware                                                |
| Success rate (no retry/warning)    | current measured rate   | Must not drop                                                                        |
| Accuracy (chunk hash verify pass)  | current measured rate   | Must not drop                                                                        |
| Huge single-payload throughput     | current measured MB/s   | Must not drop                                                                        |
| Behavior across mixed device specs | untested today          | No starving low-spec devices; no capping high-spec devices below hardware capability |

**If any change under test regresses one of these, revert the change —
do not keep tuning in production. Tune in the Section 4 test harness
first.**

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 1 — Design Principles &amp; Gate
Contract</strong></p>
<p><strong>Work on this section alone. Files to have open:</strong>
config.py, MODULARIZATION.md (for the L0 import rule)</p>
<p><strong>Goal of this section:</strong> Agree on the vocabulary and
hard rules before any code is written. Everything in Sections 2–4
depends on getting this section right first.</p></td>
</tr>
</tbody>
</table>

1.1 Why the single DYNAMIC_MAX_LANES constant is being replaced

config.py currently computes DYNAMIC_MAX_LANES = max(4, min(16,
CPU_CORES\*2)) once, at import time, from CPU core count alone. It never
changes again for the life of the process, and it ignores RAM, disk,
network, and Google Drive/Firebase quota entirely. That is the entire
problem this upgrade solves — one static number standing in for five
different resources that all vary independently, live, on every real
run.

1.2 Core design principles

- No performance ceiling. A gate's increase is never capped by a
  hand-picked constant like the old min(16, ...). Every gate climbs
  until it hits its own safety ceiling or receives a warning.

- One safety ceiling per gate — derived from physical facts (RAM
  headroom, disk free space, Google's documented API rate limit,
  measured NIC bandwidth), never from tuning. This is a circuit breaker,
  not a target; AIMD should rarely touch it in normal operation.

- One floor per gate — derived from that specific device's own
  calibration (Section 2), never a global constant. Guarantees forward
  progress even on the weakest device in the fleet.

- All AIMD steps are relative to the device's own calibrated baseline,
  never an absolute number. The same code must behave sanely on a 4-core
  laptop and a 32-core server.

- Decisions are windowed, never single-sample. One slow chunk must never
  trigger a decrease; one fast chunk must never trigger an increase.

- Local gates are fleet-blind by design. The Fleet Coordination Layer
  (Section 3) is the only thing that knows about resources shared across
  MPSAS servers (Firebase project quota, Drive quota).

- The current known-good throughput (9,000–11,000 files/hour) is itself
  a live floor, independent of what any individual gate reports (Section
  4.3).

- Asymmetric by design: decrease is always the safe/fast direction,
  increase is the cautious/slow direction. Any future change that makes
  increases faster or larger than decreases is moving away from this
  design, not improving it.

1.3 Real-life analogy (keep this framing when explaining the system to
anyone new)

A toll plaza with several checkpoints feeding one highway, not one
single gate: a parking-lot bouncer checks there's room at all (CPU/RAM);
a toll booth checks how many lanes of highway are open right now
(bandwidth); an on-ramp metering light releases traffic at a rate that
adjusts itself from downstream congestion sensors, not a fixed timer
(the AIMD step); highway patrol watches for accidents further down and
radios back before a pileup happens (the warning/decrease signal); a
weigh station treats trucks and motorcycles — huge payloads and
small-file bursts — under different sub-policies on the same road.

1.4 The gate chain (five gates, one derived)

| **Gate**             | **Sensor**                                             | **Type**            | **Runs**           |
|----------------------|--------------------------------------------------------|---------------------|--------------------|
| 0 — Admission        | CPU %, RAM %                                           | AIMD, soft          | every monitor tick |
| 1 — Bandwidth        | achieved MB/s (measured, not rated)                    | AIMD, soft          | every monitor tick |
| 2 — Disk I/O         | achieved read/write MB/s, queue depth                  | AIMD, soft          | every monitor tick |
| 3 — API quota        | Drive/Firebase response headers, 429/503               | authoritative, hard | every API call     |
| 4 — Concurrency pool | derived = min(gate0, gate1, gate2, gate3, fleet_lease) | derived             | every monitor tick |

Gate 4's value is the only number that resizes the actual thread pool /
semaphore in transfer.py. No other gate touches concurrency directly —
this keeps the chain a strict pipeline, matching the L0→L4 "only depend
on what's below you" rule this project already follows.

1.5 Ordering rule — why the chain runs in this specific order

- Gate 0 gates everything else. Cheapest check, runs first; if it says
  no, nothing downstream is evaluated that tick.

- Gate 1 (bandwidth) and Gate 2 (disk) run in parallel — independent of
  each other, dependent only on Gate 0 passing.

- Gate 3 (API quota) is checked per-request, not per-tick — it is
  authoritative, not AIMD-estimated, because Google will simply reject
  you if you're wrong; read the real quota headers, don't guess.

- Gate 4 is always derived, never independently set — it's the min() of
  the other four (plus the fleet lease from Section 3). This is the
  single number handed to the executor.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Do not add a hand-picked ceiling</strong></p>
<p>If a gate seems to climb too high in testing, fix it with a tighter
safety-ceiling formula (Section 1.2, physical/derived) or a stricter
window rule (Section 2), never an arbitrary cap. Arbitrary caps are
exactly what this upgrade removes; reintroducing one silently re-caps
high-spec hardware below its real capability.</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 2 — Per-Device Gates &amp;
Calibration</strong></p>
<p><strong>Work on this section alone. Files to have open:</strong>
state.py, config.py, utils.py</p>
<p><strong>Goal of this section:</strong> Implement the Gate object, the
windowed AIMD math, and the startup calibration pass that makes every
gate's numbers relative to the device it's running on. This section
extends the adaptive machinery that already exists in state.py
(_adjust_velocity, TRANSFER_SEMAPHORE) rather than replacing
it.</p></td>
</tr>
</tbody>
</table>

2.1 Relationship to existing state.py adaptive logic

state.py already contains a primitive velocity throttle:
\_adjust_velocity(work_done) speeds up or slows down the global polling
delay (current_wait_delay) based on whether work happened and current
headroom, and TRANSFER_SEMAPHORE already bounds concurrent transfers.
This upgrade does not remove either — Gate 0 (Admission) formalizes and
extends \_adjust_velocity's headroom check into a full AIMD gate, and
Gate 4's derived value becomes the size fed into TRANSFER_SEMAPHORE
instead of the current static DYNAMIC_MAX_LANES import.

2.2 The Gate object contract

Every local gate (0, 1, 2) implements the same interface — this
uniformity means the AIMD math is written and unit-tested once and
reused three times.

class Gate:

def \_\_init\_\_(self, name, floor, safety_ceiling, window_size=20,

increase_step_pct=0.05, decrease_factor=0.5, cooldown_ticks=3):

self.name = name

self.floor = floor \# calibrated per device, 2.4

self.safety_ceiling = safety_ceiling \# physical limit, 2.3

self.current_limit = floor \# start conservative, climb up

self.window = collections.deque(maxlen=window_size)

self.increase_step_pct = increase_step_pct

self.decrease_factor = decrease_factor

self.cooldown_ticks = cooldown_ticks

self.\_cooldown_remaining = 0

def record_sample(self, ok: bool, latency_ms: float): ...

def evaluate(self) -\> float:

"""Called once per monitor tick. Must never return a value

outside \[floor, safety_ceiling\]."""

2.3 Safety ceilings — the formula per gate

| **Gate**        | **Safety ceiling formula**                                                                                                                               |
|-----------------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| 0 — Admission   | min(LOGICAL_CORES\*4, ram_available_mb / avg_worker_mb_footprint) — leave 15–20% RAM headroom; never compute against 100% free RAM                       |
| 1 — Bandwidth   | measured link capacity from the calibration pass (2.4), not the NIC's rated speed                                                                        |
| 2 — Disk I/O    | measured sustained write MB/s from calibration, capped so free disk space isn't exhausted mid-transfer (reserve ≥2× the largest expected file)           |
| 3 — API quota   | read directly from Drive/Firebase documented limits or response headers — not calibrated, looked up and hard-coded with a comment linking the source doc |
| 4 — Concurrency | not independently set — always min() of the others plus the Section 3 fleet lease                                                                        |

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Never use an instantaneous reading for a
ceiling</strong></p>
<p>Use a smoothed/rolling value for RAM, disk, and bandwidth ceilings. A
single momentary RAM spike computed straight into the ceiling formula
will permanently under-provision an otherwise healthy device.</p></td>
</tr>
</tbody>
</table>

2.4 Startup calibration pass

Runs once per process start, before the monitor loop begins, so every
AIMD step below is relative to this device's own measured baseline
rather than a constant tuned on different hardware.

- CPU/RAM baseline: sample psutil.cpu_percent() and virtual_memory()
  over a 2-second idle window.

- Bandwidth baseline: upload + download a small known blob (e.g. 2MB) to
  Drive 3 times, take the median (not the average — one bad sample
  shouldn't skew the baseline).

- Disk baseline: write + read a throwaway 50MB temp file in SERVER_DIR,
  measure achieved MB/s both directions.

- Set each gate's floor = worst observed value during calibration (start
  conservative).

- Set each gate's initial current_limit = floor (never start
  optimistic).

- Log the full calibration result at INFO level — the single most useful
  line for diagnosing a "why is this device slow" report.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Don't calibrate under fleet load</strong></p>
<p>If calibration runs while other MPSAS servers are already
transferring, the bandwidth/API baseline will read artificially low.
Check the Section 3 global cooldown flag before calibrating; if active,
wait it out or tag the result as "taken under load" so it isn't treated
as this device's true ceiling.</p></td>
</tr>
</tbody>
</table>

2.5 The AIMD decision — windowed, never single-sample

def evaluate(self):

if self.\_cooldown_remaining \> 0:

self.\_cooldown_remaining -= 1

return self.current_limit

if len(self.window) \< self.window.maxlen:

return self.current_limit \# not enough data yet, hold steady

failures = sum(1 for ok, \_ in self.window if not ok)

p95 = percentile(\[lat for \_, lat in self.window\], 95)

\# Decrease needs TWO corroborating signals in the window — anti-thrash
rule.

if failures \>= 2 or p95 \> self.latency_threshold_ms:

self.current_limit = max(self.floor, self.current_limit \*
self.decrease_factor)

self.\_cooldown_remaining = self.cooldown_ticks

log.warning(f"\[Gate:{self.name}\] DECREASE -\>
{self.current_limit:.2f}")

return self.current_limit

\# Clean window: additive increase, RELATIVE step (hardware-portable).

proposed = self.current_limit \* (1 + self.increase_step_pct)

self.current_limit = min(self.safety_ceiling, proposed)

return self.current_limit

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — The most common way this design gets quietly
broken</strong></p>
<p>Reacting to the latest sample only, instead of the windowed
multi-signal check above, is the #1 way a hand-rolled adaptive system
ends up performing worse than the static config it replaced. This was
flagged twice in design review — do not reintroduce it during a
refactor.</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 3 — Fleet Coordination Layer</strong></p>
<p><strong>Work on this section alone. Files to have open:</strong>
firebase_client.py, config.py</p>
<p><strong>Goal of this section:</strong> Add the shared layer that
stops multiple MPSAS servers from independently ramping up at the same
time against the one Drive quota / one Firebase project they all share
(the "thundering herd" problem). This section is additive — it does not
touch the existing ProjectSync/* Firebase paths.</p></td>
</tr>
</tbody>
</table>

3.1 Why per-device gates alone are not enough

Sections 1–2 make every device individually smart, but every device's
Gate 3 is still watching a resource — Drive quota, Firebase project —
that is pooled across the whole fleet, not owned by that device. If
several servers each independently see a clean local window and increase
at roughly the same monitor tick, they can jointly exceed the shared
quota even though every device's own gates reported healthy right up to
that instant. Analogy: five waiters in one restaurant, each correctly
reading their own tables as calm, all send more orders to the one shared
kitchen in the same minute.

3.2 Firebase schema (new, additive)

Fleet/

\<project\>/

quota_tokens: \<int\> \# shared pool, atomic transaction only

quota_tokens_max: \<int\> \# refill ceiling, from Drive's documented
quota

quota_refill_rate: \<int\> \# tokens/sec added back

global_cooldown_until: \<server_timestamp\> \# ServerValue.TIMESTAMP,
never local time

fleet_metrics/

\<device_name\>/

files_per_hour: \<float\>

success_rate: \<float\>

last_heartbeat: \<server_timestamp\>

Scoped under \<project\> so unrelated projects never throttle each
other.

3.3 Token lease — extends the existing \_fb_transaction pattern

def try_lease(project: str, requested: int) -\> int:

"""Returns tokens actually granted (may be less than requested, or
0)."""

new_val = \_fb_transaction(f"Fleet/{project}/quota_tokens",

lambda cur: max(0, (cur or QUOTA_TOKENS_MAX) - requested))

granted = requested \# derive actual granted amount from the transaction
delta

log.debug(f"\[Fleet\] lease project={project} requested={requested}
granted={granted}")

return granted

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Gate 4's derived limit must respect the
lease</strong></p>
<p>Effective concurrency is always min(local_derived_limit,
tokens_granted). If a future change increases concurrency without
checking the lease, the thundering-herd problem this layer exists to
prevent comes right back.</p></td>
</tr>
</tbody>
</table>

3.4 Global cooldown broadcast

When any server sees a 429/503 from Drive or Firebase, it writes
Fleet/\<project\>/global_cooldown_until using a server timestamp. Every
other server checks this flag before increasing (cheap read, same tick
as Gate 0). One server's bad news becomes everyone's caution
immediately, instead of five servers independently rediscovering the
same limit.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Never use local device time for a shared
flag</strong></p>
<p>Use server timestamps only. Clock skew between devices will cause the
cooldown flag to be honored inconsistently across the fleet — always
verify with the Section 4.4 clock-skew test.</p></td>
</tr>
</tbody>
</table>

3.5 Jitter on re-increase

resume_delay = base_tick_interval \* (1 + random.uniform(0, 0.3))

Applied once, on the first tick after a shared cooldown expires, per
device. Without this, every server that received the same cooldown
signal re-tests the limit at the same instant — a smaller, faster repeat
of the same herd problem.

3.6 Stale lease expiry

Token leases and fleet_metrics/\<device\> heartbeats both carry a
last_heartbeat. Any entry older than 2 × MONITOR_TICK_INTERVAL is
treated as dead; its tokens are folded back into the pool by whichever
server notices first (idempotent, safe to race). This reuses the same
"abandoned entry" pattern already established by TRANSFER_TIMEOUT /
RETRY_WAIT_SECONDS in config.py — don't invent a second timeout
convention for the same idea.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 4 — Integration, Testing, Logging &amp;
Rollout</strong></p>
<p><strong>Work on this section alone. Files to have open:</strong>
transfer.py, sync_ops.py, janitor.py (as a pattern reference),
config.py</p>
<p><strong>Goal of this section:</strong> Wire Gate 4's derived value
into the real thread pool, add the throughput-floor safety net, define
the logging standard, and run the phased rollout without regressing the
current 9,000–11,000 files/hour baseline.</p></td>
</tr>
</tbody>
</table>

4.1 Where the monitor loop lives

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

4.2 What changes in transfer.py / sync_ops.py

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

4.3 Fleet-wide throughput floor (protects the 9,000–11,000 files/hour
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

4.4 Testing protocol — all 8 required before this ships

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

Log every run's full metrics (throughput, success rate, accuracy,
per-gate limit history) to file for later comparison — this is what
turns "we think it's better" into "we can prove it's better." These 8
should become a permanent regression suite, not a one-time check.

4.5 Debug logging standard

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

4.6 Rollout plan

| **Step** | **What**                                                                                   | **Gate to proceed**                                                                                                                       |
|----------|--------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| 1        | Instrumentation only — calibration + sensor logging, no behavior change                    | Baseline metrics correctly captured on real hardware                                                                                      |
| 2        | Implement Gate class, unit test AIMD math in isolation (mock sensors)                      | Windowed increase/decrease logic matches 2.5 exactly                                                                                      |
| 3        | Wire Gates 0–3 via throttle_monitor.py; replace DYNAMIC_MAX_LANES in transfer.py           | Runs without error on dev hardware                                                                                                        |
| 4        | Run single-device tests 1–5 on ≥2 different hardware specs                                 | All 5 pass before proceeding                                                                                                              |
| 5        | Add Fleet Coordination Layer behind a feature flag; run fleet tests 6–8 with 2–3 instances | All 3 pass before enabling by default                                                                                                     |
| 6        | Enable throughput-floor enforcement (4.3) last                                             | Should rarely trigger once tuned; if it triggers constantly, something upstream is miscalibrated — investigate before disabling the check |
| 7        | Ship with debug logging (4.5) in place from day one                                        | Never add logging retroactively after an incident — by then the data is already gone                                                      |

4.7 Full caution list (all sections, gathered here for quick reference)

- No hand-picked performance ceiling, ever — tighten the safety-ceiling
  formula or the window rule instead (1.5, 2.3).

- No absolute AIMD steps — every increase/decrease is relative to the
  device's own calibrated baseline (2.4).

- No single-sample decisions — every decrease requires the windowed,
  multi-signal check (2.5).

- No bypassing the fleet lease from a local gate — Gate 4 is always
  min(local, fleet_lease) (3.3).

- No local device time for shared Firebase flags — server timestamps
  only (3.4).

- Don't treat the 9,000–11,000 files/hour baseline as a one-time target
  — it's a live floor, checked every tick (4.3).

- Don't calibrate while fleet-wide cooldown is active — numbers taken
  under contention under-provision the device until next restart (2.4).

- Don't blend the small-file baseline and the huge-payload baseline into
  one number — track them separately (4.3).

- When in doubt, decrease is always the safe direction; increase is the
  risky one — keep that asymmetry in any future refactor (1.2).

*End of guide. Keep Sections 1 (safety-ceiling/floor formulas) and 3.2
(Firebase schema) as the source of truth for tuning — update this
document, not just code comments, any time a formula changes.*
