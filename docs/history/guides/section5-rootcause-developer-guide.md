> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS — Section 5 Developer Guide**

*Root-Cause Remediation & Full Adaptive Wire-Up*

Companion to MPSAS_Dynamic_MultiGate_Developer_Guide.docx (Sections 1–3,
shipped v25.1–v25.3), MPSAS_Section4_Split_Developer_Guide.docx
(Sections 4A–4C, shipped v25.4A–v25.4E),
sync_engine_developer_guide.docx (the L0–L4 layering rule), and
core_py_audit_report.docx (the pre-modular legacy core.py). This guide
answers the audit findings from the shipped v25.4E build — the frozen
AIMD gates, the units mismatch feeding Gate 4, the permanently-disabled
large-payload safety net, the missing requeue path, the guessed
fleet-quota/worker-footprint constants, and the still-open real-hardware
fleet-test gate.

Explicit decision this guide implements: no surface-level patches. Every
fix below is a root-cause fix — designed so the same class of bug cannot
recur on different hardware, a different network, or in a future gate
nobody has written yet. Where a fix is long, it stays long; a shorter
band-aid was considered and explicitly rejected in each section below.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Non-negotiable success criteria — apply to
every section in this guide</strong></p>
<p>Small-file burst throughput: 9,000–11,000 files/hour today. Every fix
below must sustain or beat this on the same reference hardware — never
degrade it.</p>
<p>Success rate and chunk-hash accuracy: whatever this build currently
measures must not drop as a side effect of any fix in this guide.</p>
<p>Huge single-payload throughput (2.45–4.59 MB/s achieved band, from
the real GODS run): must not regress.</p>
<p>If any change under test regresses one of these, revert the change
and fix it in the test harness first — do not keep tuning in
production.</p></td>
</tr>
</tbody>
</table>

Why this is Section 5, not a patch to Section 4

Sections 1–4 (v25.1–v25.4E) built and shipped the multi-gate AIMD
system. The audit and the follow-up technical review found the system is
wired and running, but several of its numbers were placeholders, one
dimensional-units bug made Gate 4 "accidentally plausible" rather than
correct, and the fleet layer has never been proven on real hardware
against the corrected pool key. Section 5 is the remediation pass: it
does not touch the architecture Sections 1–4 established (the five-gate
chain, the L0–L4 layering, the windowed AIMD contract) — it corrects how
each gate's numbers are produced and consumed, and finishes the wiring
Section 4 left inert.

How this guide is organized

Six independently workable sub-sections, same convention as the Section
4 split: small file list, one clear goal, worked in order because 5B
depends on 5A's corrected floors, 5C depends on 5B's corrected lane
math, 5D depends on 5C's dedicated pool existing, 5E is independent
research + fleet-client work, and 5F only makes sense once 5A–5E exist.

| **\#** | **Sub-section**                    | **Root cause it fixes**                                                               | **Files to have open**                                                                 |
|--------|------------------------------------|---------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------|
| 5A     | Calibration Correctness            | floor==ceiling on bandwidth & disk_io gates; under-sized calibration probe            | calibration.py, gate.py (reference), config.py                                         |
| 5B     | Units & Lane Derivation            | Mbps/MB/s fed into min() as if they were lane counts                                  | throttle_monitor.py, gate.py, config.py, calibration.py (reference)                    |
| 5C     | Large-Payload Lane & Real Baseline | BASELINE_MBPS_LARGE=None; shared pool for small+huge files                            | throttle_monitor.py, transfer.py, sync_ops.py, apply_ops.py, config.py, calibration.py |
| 5D     | Requeue & Targeted Enforcement     | aborted files never retried; enforcement flag has no action defined                   | sync_ops.py, apply_ops.py, throttle_monitor.py, state.py                               |
| 5E     | Fleet Quota Realism & Real Testing | guessed Drive quota constants; worker-footprint guess; fleet tests never run for real | fleet_client.py, calibration.py, tests/, CAUTION_REFERENCE.md                          |
| 5F     | Full Wire-Up & Canary Rollout      | turning the corrected stack on end-to-end without ever going below baseline           | throttle_monitor.py, VERSION, CHANGES_v25.x.md, CAUTION_REFERENCE.md                   |

*End of section. Deliverable: a shared understanding of the six
sub-sections and the non-negotiable success criteria they all report
back to.*

Section 5A — Calibration Correctness

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 5A — Calibration Correctness</strong></p>
<p><strong>Work on this section alone.</strong> calibration.py, gate.py
(pattern reference — do not modify), config.py.</p>
<p><strong>Goal of this section:</strong> Fix the root cause of the
floor==ceiling bug for every AIMD gate, present and future — not just
today's two affected gates — and fix the undersized calibration probe
that produced an unrepresentative bandwidth baseline.</p></td>
</tr>
</tbody>
</table>

5A.1 What is actually broken, and why it is systemic

bandwidth_floor = bandwidth_ceiling and disk_floor = disk_ceiling if
disk_ceiling \> 0 else 0.0. Both gates report DECREASE correctly (the
sensor works — the audit's 34 identical-value DECREASE warnings prove
it), but Gate.evaluate()'s decrease line is max(self.floor,
self.current_limit \* self.decrease_factor). When floor equals ceiling,
current_limit starts at floor and can never rise above ceiling=floor in
the first place, so the decrease clamp has nothing below it to fall to.
The gate is architecturally incapable of ever being below its own
starting point.

This is not two isolated typos. Look at where each number comes from:
bandwidth_ceiling is the median of 3 real trials, and floor is simply
set equal to it — there was never a second, distinct number captured to
give the floor somewhere to go. disk_ceiling is worse: only ONE trial
runs, so there is not even a median to fall back on. Both gates share
the same underlying gap: calibration captures a single "typical
achieved" statistic per resource and reuses that one number for both
bounds. Any future gate built the same way — a hypothetical Gate 5
someone adds next quarter following this same calibration pattern — will
reproduce this exact bug. Fixing it at the instance level (hand-pick a
floor for bandwidth and disk_io today) would leave the pattern itself
broken.

5A.2 The root-cause fix: a structural invariant, not a hand-picked
fraction

Two changes, applied to the calibration pattern itself so every gate it
produces — today's three and any future one — gets a valid,
non-collapsed \[floor, ceiling\] range automatically:

\(1\) Capture variance, not just a single statistic

Bandwidth already runs 3 trials and takes the median for the ceiling —
extend it to also keep the minimum observed trial. Disk currently runs
only 1 trial; bring it up to the same 3-trial pattern bandwidth already
uses, so it has real variance to work with too.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># calibration.py — extend the existing trial loops (do not
replace them)</p>
<p>def _sample_disk_baseline(trials: int = DISK_CALIBRATION_TRIALS):</p>
<p>"""Now mirrors _sample_bandwidth_baseline's own pattern: N
trials,</p>
<p>keep every sample, not just the last one. DISK_CALIBRATION_TRIALS</p>
<p>defaults to 3 — matching BANDWIDTH_TRIALS, so both resources get
the</p>
<p>same statistical footing instead of disk being a single-sample</p>
<p>special case."""</p>
<p>write_samples, read_samples = [], []</p>
<p>for trial in range(1, trials + 1):</p>
<p>w_mbps, r_mbps = _run_one_disk_trial() # existing single-trial logic,
now looped</p>
<p>write_samples.append(w_mbps)</p>
<p>read_samples.append(r_mbps)</p>
<p>return write_samples, read_samples</p></td>
</tr>
</tbody>
</table>

\(2\) Derive the floor from measured variance AND from the gate's own
decrease_factor

A gate's floor must satisfy one structural invariant regardless of
hardware, network, or which gate it is: floor \<= ceiling \*
decrease_factor. If that invariant does not hold, a DECREASE can never
do anything — which is exactly today's bug, generalized into a rule
instead of a per-gate accident. The fix computes the floor from real
observed variance first, then enforces the invariant as a hard backstop:

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># calibration.py — new shared helper, used by every AIMD gate's
calibration,</p>
<p># not just bandwidth/disk_io. This is the actual root-cause fix.</p>
<p>FLOOR_VARIANCE_MARGIN = 0.85 # floor sits at 85% of the worst trial
observed,</p>
<p># not at the same value as the typical/ceiling trial</p>
<p>def derive_floor(samples: list[float], ceiling: float,
decrease_factor: float) -&gt; float:</p>
<p>"""Root-cause fix for the floor==ceiling bug (audit items 1-2).</p>
<p>Generalizes to ANY future gate built from N calibration trials —
this</p>
<p>is a pattern-level fix, not a bandwidth/disk_io-specific one.</p>
<p>"""</p>
<p>if len(samples) &gt;= 2:</p>
<p>variance_floor = min(samples) * FLOOR_VARIANCE_MARGIN</p>
<p>else:</p>
<p># Only one trial available (shouldn't happen once 5A.2(1) ships,</p>
<p># but fail toward the invariant below rather than
floor==ceiling).</p>
<p>variance_floor = ceiling</p>
<p># Structural invariant: a decrease must be able to move the
needle.</p>
<p># This is tied to THIS gate's own decrease_factor, not a global</p>
<p># constant — a gate configured with a gentler decrease_factor
(say</p>
<p># 0.8 instead of 0.5) automatically gets a shallower floor too.</p>
<p>invariant_floor = ceiling * decrease_factor</p>
<p>floor = min(variance_floor, invariant_floor)</p>
<p>if floor &gt;= ceiling:</p>
<p>log.warning(f"[Calibration] derive_floor: variance-derived floor
"</p>
<p>f"({floor:.3f}) still &gt;= ceiling ({ceiling:.3f}) after "</p>
<p>f"the decrease_factor backstop — this device's "</p>
<p>f"calibration trials had near-zero variance. Forcing "</p>
<p>f"floor = ceiling * decrease_factor so DECREASE is not "</p>
<p>f"silently inert; recalibrate later once real traffic "</p>
<p>f"produces more representative samples.")</p>
<p>floor = invariant_floor</p>
<p>return max(0.0, floor)</p></td>
</tr>
</tbody>
</table>

bandwidth_floor and disk_floor are now both computed with
derive_floor(samples, ceiling, gate_decrease_factor) instead of being
set equal to the ceiling. admission_floor already comes from a genuinely
different formula (min(admission_ceiling, max(1.0, LOGICAL_CORES))) and
is unaffected — it was the one gate the audit confirmed actually has
room to move.

5A.3 The undersized calibration probe (audit item 4)

The bandwidth probe measured 6.52 Mbps (~0.8 MB/s) at startup against a
2MB blob, while the same run's real sustained large-chunk transfers
achieved 2.45–4.59 MB/s. A 2MB probe does not exercise the same transfer
profile as a 10MB CHUNK_SIZE transfer — different TCP ramp-up behavior,
different per-request overhead ratio. Root-cause fix: calibrate at the
size production code actually uses, and make the trial count
self-adjusting on measured confidence rather than a fixed 3.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># calibration.py</p>
<p>BANDWIDTH_BLOB_MB = CHUNK_SIZE // (1024 * 1024) # was a fixed 2MB;
now tracks</p>
<p># config.CHUNK_SIZE directly —</p>
<p># if CHUNK_SIZE ever changes,</p>
<p># calibration automatically</p>
<p># measures the right size again.</p>
<p>CALIBRATION_CV_THRESHOLD = 0.25 # coefficient of variation
(stdev/mean)</p>
<p>MAX_CALIBRATION_TRIALS = 6 # hard cap so startup time stays
bounded</p>
<p>def _sample_bandwidth_baseline(min_trials=BANDWIDTH_TRIALS,
blob_mb=BANDWIDTH_BLOB_MB):</p>
<p>samples = []</p>
<p>for trial in range(1, MAX_CALIBRATION_TRIALS + 1):</p>
<p>samples.append(_run_one_bandwidth_trial(blob_mb))</p>
<p>if trial &gt;= min_trials:</p>
<p>cv = statistics.stdev(samples) / statistics.mean(samples)</p>
<p>if cv &lt;= CALIBRATION_CV_THRESHOLD:</p>
<p>break</p>
<p>else:</p>
<p>log.warning(f"[Calibration] Bandwidth CV never dropped below "</p>
<p>f"{CALIBRATION_CV_THRESHOLD} after {MAX_CALIBRATION_TRIALS} "</p>
<p>f"trials — proceeding with a noisier baseline than usual; "</p>
<p>f"this device's network conditions were unstable during "</p>
<p>f"startup.")</p>
<p>return samples</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Never hardcode FLOOR_VARIANCE_MARGIN or a floor
fraction per gate</strong></p>
<p>derive_floor() ties the floor to THIS gate's own decrease_factor, on
purpose. A future gate with a different decrease_factor must get a
correspondingly different floor automatically — do not special-case a
gate name inside derive_floor().</p>
<p>Calibration blob size must track CHUNK_SIZE (config.py). If
CHUNK_SIZE is ever changed without recalibrating, the bandwidth baseline
is measuring the wrong transfer profile again — treat any CHUNK_SIZE
change as a forced recalibration.</p>
<p>Raising MAX_CALIBRATION_TRIALS trades a longer, more confident
startup for slower boot. Six trials at 2 seconds each is worst-case ~12s
added to startup — acceptable; do not raise this past what a real device
boot budget allows without checking with whoever owns deployment
timing.</p></td>
</tr>
</tbody>
</table>

5A.4 Tie-back to the non-negotiable success criteria

This section changes floors only — every safety_ceiling formula (2.3 of
the original guide) is untouched, so the AIMD climb toward the ceiling,
and therefore peak achievable throughput, is unaffected. What changes is
that DECREASE now genuinely lowers the limit when the windowed check
fires, which is a correctness fix, not a performance change — it should
not, by itself, move the 9,000–11,000 files/hour baseline. Confirm this
explicitly in 5F's re-run: floors moving should not, on their own,
change steady-state throughput on healthy hardware, only behavior under
real degradation.

*End of section. Deliverable: derive_floor() lands in calibration.py,
bandwidth and disk_io floors are computed from it (never set equal to
their ceiling again), disk calibration runs 3 trials like bandwidth, and
the bandwidth blob size tracks CHUNK_SIZE with a confidence-based trial
count. Nothing downstream (throttle_monitor.py, transfer.py) changes yet
— that is 5B.*

Section 5B — Units Correctness & Lane Derivation

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 5B — Units Correctness &amp; Lane
Derivation</strong></p>
<p><strong>Work on this section alone.</strong> throttle_monitor.py,
gate.py, config.py; calibration.py (reference only — 5A already
shipped).</p>
<p><strong>Goal of this section:</strong> Stop feeding Mbps and MB/s
numbers directly into the same min() call as a lane count. Build one
reusable, general conversion so this cannot silently happen again in a
future gate.</p></td>
</tr>
</tbody>
</table>

5B.1 What is actually broken

In throttle_monitor.py's \_run_tick(), local_limits collects
admission.evaluate() (a count — "how many workers can run"),
bandwidth.evaluate() (Mbps — a rate), and disk_io.evaluate() (MB/s — a
different rate), then takes min(local_limits) as if all three were the
same kind of number. The result, 6, looked plausible purely by
coincidence — a real link at 0.8 MB/s and a formula error produced a
number in the same rough range as a sane lane count would be. Change the
link speed and the coincidence stops holding; nothing about the current
code would catch that, because it was never actually computing a lane
count from bandwidth in the first place.

5B.2 The root-cause fix: convert to lanes at the source, with one
reusable formula

The general, hardware-and-network-independent relationship: if a
resource sustains B bytes/sec, and each lane's chunk must finish within
a target number of seconds to avoid tripping the gate's own
latency_threshold_ms, then the number of lanes that resource can sustain
is B \* target_seconds / bytes_per_chunk. This is not tuned to today's
specific network — it re-derives the right lane count from whatever B,
target_seconds, and bytes_per_chunk are at the time it runs, on any
device, forever.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># gate.py — new shared helper. Lives here (L0) rather than in</p>
<p># throttle_monitor.py (L4) so ANY layer, present or future,
converts</p>
<p># a rate into a lane count the same way — one formula, one place.</p>
<p>def rate_to_lanes(achieved_rate_mbps_or_mb_s: float, *, unit:
str,</p>
<p>bytes_per_chunk: int, target_seconds_per_chunk: float) -&gt; int:</p>
<p>"""Converts a measured RATE (Mbps or MB/s) into a LANE COUNT —
the</p>
<p>only thing that may legally enter Gate 4's min() alongside the</p>
<p>admission gate's already-a-count value.</p>
<p>unit: 'mbps' (bits/sec, /8 to get bytes) or 'mb_s' (already
bytes/sec*1e6).</p>
<p>"""</p>
<p>if unit == "mbps":</p>
<p>bytes_per_sec = achieved_rate_mbps_or_mb_s * 1_000_000 / 8</p>
<p>elif unit == "mb_s":</p>
<p>bytes_per_sec = achieved_rate_mbps_or_mb_s * 1_000_000</p>
<p>else:</p>
<p>raise ValueError(f"rate_to_lanes: unknown unit {unit!r} — must be
"</p>
<p>f"'mbps' or 'mb_s'; refusing to guess.")</p>
<p>per_lane_bytes_per_sec = bytes_per_chunk /
target_seconds_per_chunk</p>
<p>lanes = bytes_per_sec / per_lane_bytes_per_sec if
per_lane_bytes_per_sec &gt; 0 else 0</p>
<p>return max(1, int(lanes))</p></td>
</tr>
</tbody>
</table>

target_seconds_per_chunk must not be picked independently of
Gate.latency_threshold_ms — if the two drift apart, the lane-count
formula could recommend a concurrency level that the same gate's own
AIMD check would immediately flag as "too slow" (p95 \>
latency_threshold_ms), producing an increase/decrease oscillation.
Derive it from the threshold with margin, in one place:

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># config.py</p>
<p>TARGET_SECONDS_PER_CHUNK_MARGIN = 0.6 # target finishes well inside
the</p>
<p># latency threshold, not right at it</p>
<p>def target_seconds_per_chunk(gate) -&gt; float:</p>
<p>return (gate.latency_threshold_ms / 1000.0) *
TARGET_SECONDS_PER_CHUNK_MARGIN</p></td>
</tr>
</tbody>
</table>

5B.3 Wiring it into throttle_monitor.py's tick

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># throttle_monitor.py — _run_tick(), replacing the raw
min(local_limits)</p>
<p>from .gate import rate_to_lanes, target_seconds_per_chunk</p>
<p>from .config import CHUNK_SIZE</p>
<p>local_limits_as_lane_counts = [] # name is deliberate — see CAUTION
below</p>
<p>for name in ("admission", "bandwidth", "disk_io"):</p>
<p>gate = LOCAL_GATES.get(name)</p>
<p>if gate is None:</p>
<p>continue</p>
<p>raw = gate.evaluate()</p>
<p>if name == "admission":</p>
<p>lanes = raw # already a count — admission's ceiling formula</p>
<p># (LOGICAL_CORES*4 vs RAM headroom) IS a lane count</p>
<p># by construction; no conversion needed or correct here.</p>
<p>elif name == "bandwidth":</p>
<p>lanes = rate_to_lanes(raw, unit="mbps",
bytes_per_chunk=CHUNK_SIZE,</p>
<p>target_seconds_per_chunk=target_seconds_per_chunk(gate))</p>
<p>elif name == "disk_io":</p>
<p>lanes = rate_to_lanes(raw, unit="mb_s",
bytes_per_chunk=CHUNK_SIZE,</p>
<p>target_seconds_per_chunk=target_seconds_per_chunk(gate))</p>
<p>local_limits_as_lane_counts.append(lanes)</p>
<p>local_derived = min(local_limits_as_lane_counts) if
local_limits_as_lane_counts else get_gate4_limit()</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Never feed a raw Mbps/MB/s number into a
lane-count min() again</strong></p>
<p>The variable is deliberately named local_limits_as_lane_counts, not
local_limits — a future edit that appends a raw rate back into this list
should look wrong on sight. Keep the name explicit if this code is
refactored.</p>
<p>Recompute lanes every tick from the CURRENT gate.evaluate() output —
never cache a lane count from calibration time. Bandwidth changes live
during a run; the conversion must track it live too, or Gate 4 goes
stale exactly the way the old static DYNAMIC_MAX_LANES constant did.</p>
<p>target_seconds_per_chunk must always stay derived from
latency_threshold_ms (via the margin constant), never hand-picked per
gate — a hand-picked target that drifts from the AIMD threshold
reintroduces an oscillation the windowed check was designed to
prevent.</p>
<p>admission's raw value is intentionally NOT run through
rate_to_lanes() — it is already a count. Do not "fix" this later; it
would silently corrupt the one gate that was already correct.</p></td>
</tr>
</tbody>
</table>

5B.4 A deeper structural option, flagged for 5C

An even more robust fix than converting Mbps to lanes is to stop needing
the conversion at all for the case that actually caused the audit's
190-second timeouts: shrink chunk size for large files on slow links,
instead of shrinking lane count. Same bandwidth, more/smaller chunks,
each individual chunk finishes fast, and the timeout failure mode
disappears without any unit conversion. This is the more structurally
sound long-term direction and is folded into 5C's dedicated
large-payload lane, where chunk-size adaptation naturally belongs
alongside the pool split.

5B.5 Tie-back to success criteria

Correcting the units bug changes the actual lane count Gate 4 produces —
verify in 5F's re-run that small-file throughput does not drop as a side
effect. Because rate_to_lanes() derives lanes from real achieved
bandwidth rather than an accidental units collision, the corrected
number should track hardware capability more accurately than before,
which is the direction success criteria require (sustain or beat, never
below).

*End of section. Deliverable: rate_to_lanes() lives in gate.py,
target_seconds_per_chunk() lives in config.py, and throttle_monitor.py's
tick builds local_limits_as_lane_counts through them instead of mixing
raw rates and counts in one min(). admission is explicitly excluded from
conversion, with a comment explaining why.*

Section 5C — Large-Payload Dedicated Lane & Real Baseline

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 5C — Large-Payload Dedicated Lane &amp; Real
Baseline</strong></p>
<p><strong>Work on this section alone.</strong> throttle_monitor.py,
transfer.py, sync_ops.py, apply_ops.py, config.py, calibration.py (5A's
additions).</p>
<p><strong>Goal of this section:</strong> Give large payloads their own
concurrency pool instead of sharing one with small-file bursts, and
derive BASELINE_MBPS_LARGE from real per-device calibration instead of
leaving it permanently None.</p></td>
</tr>
</tbody>
</table>

5C.1 What is actually broken

Two separate gaps that compound each other. First, BASELINE_MBPS_LARGE =
None means the large-payload throughput safety net is coded, wired, and
permanently a no-op — check_throughput_floor's large-payload branch
returns "not triggered" unconditionally because there is nothing to
compare against. Second, and more structural: small-file bursts and huge
single-payload transfers currently share one concurrency pool
(TRANSFER_SEMAPHORE, sized from one Gate 4 number). The original design
guide's own analogy — "a weigh station treats trucks and motorcycles
under different sub-policies on the same road" — describes exactly the
split that never actually got built into code. One Gate 4 number is
being asked to be simultaneously correct for two workloads with very
different chunk-to-file ratios and latency tolerances; test \#3 (mixed
workload) exists precisely because this tension was anticipated.

5C.2 Root-cause fix, part 1 — a dedicated large-payload pool

Reuse the classifier that already exists in throttle_monitor.py
(avg_chunks_per_file \>= HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD) as the
router deciding which semaphore a file's transfer acquires — not just
which baseline applies to it. This makes the split structural rather
than a shared number two workloads compete over.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># transfer.py</p>
<p>TRANSFER_SEMAPHORE = threading.Semaphore(get_gate4_limit()) #
small-file pool</p>
<p>LARGE_PAYLOAD_SEMAPHORE =
threading.Semaphore(get_large_gate4_limit()) # new, independent</p>
<p>def semaphore_for(file_meta) -&gt; threading.Semaphore:</p>
<p>"""Routes a file's transfer to the correct pool using the SAME</p>
<p>classifier throttle_monitor.py already computes fleet-wide —
reused</p>
<p>here per-file rather than inventing a second classifier."""</p>
<p>if _classify_workload(file_meta.get('avg_chunks_per_file', 1)) ==
"mbps":</p>
<p>return LARGE_PAYLOAD_SEMAPHORE</p>
<p>return TRANSFER_SEMAPHORE</p>
<p># sync_ops.py / apply_ops.py — acquire the routed semaphore instead
of</p>
<p># always acquiring TRANSFER_SEMAPHORE:</p>
<p>with semaphore_for(file_meta):</p>
<p>... # existing chunk-worker ThreadPoolExecutor logic,
unchanged</p></td>
</tr>
</tbody>
</table>

Both pools are still derived from the gate chain, not independently
invented: TRANSFER_SEMAPHORE continues to size from the existing Gate 4
(admission/bandwidth/disk_io/fleet-lease, in lane counts per 5B).
LARGE_PAYLOAD_SEMAPHORE sizes from the same gates evaluated against the
large-payload calibration numbers from 5C.3 below, then both are
proportionally capped so neither can push total concurrency above Gate
0's admission ceiling — see the caution box.

5C.3 Root-cause fix, part 2 — a real, per-device BASELINE_MBPS_LARGE

Replace the None placeholder — but not with a single number hardcoded
from one past GODS run. That number (2.45–4.59 MB/s) is specific to the
network and hardware that one run happened on; it will misfire (false
positives on a slower connection, false negatives on a faster one) the
moment conditions differ, which defeats the point of a safety net. The
generalizable fix: measure it, fresh, at every calibration, the same way
5A already measures bandwidth.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># calibration.py — extends 5A's calibration pass with one more
trial,</p>
<p># reusing the same blob-transfer machinery at CHUNK_SIZE size
(5A.3</p>
<p># already made BANDWIDTH_BLOB_MB track CHUNK_SIZE, so this trial IS
a</p>
<p># real single-chunk-sized transfer, not a separate synthetic
probe).</p>
<p>LARGE_PAYLOAD_BASELINE_MARGIN = 0.70 # floor sits 30% below the</p>
<p># calibrated achieved rate</p>
<p>def calibrate_large_payload_baseline(measured_chunk_mbps: float)
-&gt; float:</p>
<p>achieved_mb_s = measured_chunk_mbps / 8 # Mbps -&gt; MB/s, consistent
units</p>
<p>baseline = achieved_mb_s * LARGE_PAYLOAD_BASELINE_MARGIN</p>
<p>log.info(f"[Calibration] BASELINE_MBPS_LARGE (this device) = "</p>
<p>f"{baseline:.2f} MB/s (from {achieved_mb_s:.2f} MB/s achieved, "</p>
<p>f"{LARGE_PAYLOAD_BASELINE_MARGIN:.0%} margin)")</p>
<p>return baseline</p>
<p># throttle_monitor.py — replaces the module-level constant with a</p>
<p># per-process value set once calibration runs; the None default
only</p>
<p># means "calibration has not run yet", never "disabled forever".</p>
<p>BASELINE_MBPS_LARGE = None # set by run_startup_calibration(), not by
hand</p></td>
</tr>
</tbody>
</table>

As a second, independent corroboration — belt-and-suspenders, not a
replacement — also keep a rolling learned baseline from real successful
large-transfer throughput over the trailing 30–60 minutes, and use
whichever of the two is more conservative:

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p>effective_baseline = max(</p>
<p>calibrated_baseline * LARGE_PAYLOAD_BASELINE_MARGIN,</p>
<p>rolling_learned_baseline * LARGE_PAYLOAD_BASELINE_MARGIN,</p>
<p>) if rolling_learned_baseline else calibrated_baseline *
LARGE_PAYLOAD_BASELINE_MARGIN</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Never hardcode BASELINE_MBPS_LARGE from a
single past test run's numbers</strong></p>
<p>2.45–4.59 MB/s is what one run, on one network, on one device
achieved. Baking that band in as a global constant produces false
positives the first time this ships to a slower connection, and a
silently useless safety net the first time it ships to a faster one.
Always derive it fresh, per device, at calibration.</p>
<p>Adding a second semaphore changes total concurrency math.
TRANSFER_SEMAPHORE + LARGE_PAYLOAD_SEMAPHORE must never together exceed
Gate 0's admission ceiling — re-derive both proportionally from Gate 0's
output (e.g. reserve a configurable share, such as 20%, of the admission
ceiling for the large-payload pool) rather than adding an uncapped
second pool on top of the existing one.</p>
<p>Do not blend the files/hour baseline and the MB/s baseline into one
number — this was already a caution in the original guide (4A.3) and
remains true here unchanged; 5C's fix must preserve that separation, not
quietly re-merge it while restructuring the pools.</p></td>
</tr>
</tbody>
</table>

5C.4 Tie-back to success criteria

Reserving pool capacity for large payloads must not reduce the
small-file pool's share below what sustains 9,000–11,000 files/hour.
Size the reservation as a proportion of Gate 0's admission ceiling (not
a fixed lane count), and re-verify the small-file baseline test (test
\#1) on reference hardware immediately after this section ships, before
moving to 5D.

*End of section. Deliverable: LARGE_PAYLOAD_SEMAPHORE exists and is
sized independently from TRANSFER_SEMAPHORE, both capped against Gate
0's ceiling; BASELINE_MBPS_LARGE is set from real per-device calibration
(with a rolling-baseline corroboration) instead of staying None
forever.*

Section 5D — Requeue & Targeted Enforcement

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 5D — Requeue &amp; Targeted
Enforcement</strong></p>
<p><strong>Work on this section alone.</strong> sync_ops.py,
apply_ops.py, throttle_monitor.py, state.py.</p>
<p><strong>Goal of this section:</strong> Give aborted files a real path
back into the sync instead of silently dropping them, and give
ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT an actual, targeted corrective
action instead of turning it on with nothing defined to do.</p></td>
</tr>
</tbody>
</table>

5D.1 What is actually broken

Two separate gaps, both "missing behavior" rather than a wrong formula.
First, sync_ops.py's chunk-failure circuit breaker (len(chunk_payload)
\< max(1, total_chunks \* 0.5)) logs "Too many chunks failed ...
Aborting." and returns — the file is gone, with no retry-later and no
requeue. The audit confirmed 3 files hit this in the GODS run and none
came back. Second, ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT = False has been
off by design pending this section, but even once flipped on, nothing in
the codebase says what enforcement should actually DO on a sustained
breach — the guide never specified an action, so turning the flag on
today would just be a warning that fires with no corrective effect,
which is not enforcement at all.

5D.2 Root-cause fix, part 1 — bounded, backed-off auto-requeue

Reuse the same "abandoned entry" pattern the codebase already applies to
stale fleet leases (2x MONITOR_TICK_INTERVAL expiry, reclaimed
idempotently) rather than inventing a second retry convention. A
requeued file gets a bounded number of attempts with exponential
backoff, and only counts as a genuine, final failure once that budget is
exhausted.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># config.py</p>
<p>MAX_RETRY_ATTEMPTS = 3</p>
<p>RETRY_COOLDOWN_BASE_SECONDS = 30 # first retry waits ~30s</p>
<p>RETRY_COOLDOWN_BACKOFF_FACTOR = 3 # then ~90s, then ~270s</p>
<p># state.py — new persistent structure, same durability expectations
as</p>
<p># the existing fleet-lease/heartbeat entries (survive a restart).</p>
<p>PENDING_RETRY_QUEUE = {} # file_uuid -&gt; {attempt, local_path,
project, not_before_ts}</p>
<p>def enqueue_retry(file_uuid, local_path, project, attempt):</p>
<p>if attempt &gt; MAX_RETRY_ATTEMPTS:</p>
<p>log.warning(f"[Requeue] {local_path.name} exhausted "</p>
<p>f"{MAX_RETRY_ATTEMPTS} retry attempts — marking as "</p>
<p>f"PERMANENTLY FAILED, not requeuing again.")</p>
<p>mark_permanently_failed(file_uuid) # counts against success rate,
honestly</p>
<p>return</p>
<p>delay = RETRY_COOLDOWN_BASE_SECONDS * (RETRY_COOLDOWN_BACKOFF_FACTOR
** (attempt - 1))</p>
<p>not_before = _now_ts() + delay</p>
<p>PENDING_RETRY_QUEUE[file_uuid] = {</p>
<p>"attempt": attempt, "local_path": local_path,</p>
<p>"project": project, "not_before_ts": not_before,</p>
<p>}</p>
<p>log.warning(f"[Requeue] {local_path.name} chunk-failure abort "</p>
<p>f"(attempt {attempt}/{MAX_RETRY_ATTEMPTS}) — requeued, "</p>
<p>f"cooldown {delay:.0f}s")</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># sync_ops.py — the abort path, changed from a bare `return`:</p>
<p>if len(chunk_payload) &lt; max(1, total_chunks * 0.5):</p>
<p>log.error(f"[Upload] Too many chunks failed "</p>
<p>f"({len(chunk_payload)}/{total_chunks}) for "</p>
<p>f"{local_path.name}.")</p>
<p>attempt = PENDING_RETRY_QUEUE.get(file_uuid, {}).get("attempt", 0) +
1</p>
<p>state.enqueue_retry(file_uuid, local_path, project, attempt)</p>
<p>return</p></td>
</tr>
</tbody>
</table>

A separate, existing periodic pass (or a new small one following the
janitor.py cadence pattern, same as throttle_monitor.py did in Section
4A) sweeps PENDING_RETRY_QUEUE each tick and re-submits any entry whose
not_before_ts has passed.

5D.3 Root-cause fix, part 2 — enforcement action, targeted, not global

With 5C's dedicated LARGE_PAYLOAD_SEMAPHORE now existing, enforcement
can finally target the actual failure mode (large-payload bandwidth
contention) without touching the small-file pool the 9,000–11,000
files/hour baseline depends on. Recovery is gradual — the normal Gate
AIMD climb, never an instant jump back — matching the guide's own
"decrease is the safe direction, increase is cautious" asymmetry (1.2).

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># throttle_monitor.py</p>
<p>SUSTAINED_RECOVERY_TICKS = 5 # consecutive clean ticks required
before</p>
<p># the large-payload pool is allowed to</p>
<p># climb again, not just stop shrinking</p>
<p>def _on_throughput_floor_breach(project, tick_num):</p>
<p>"""The action ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT actually takes
—</p>
<p>previously undefined. Targets ONLY the large-payload pool."""</p>
<p>global _large_payload_recovery_counter</p>
<p>_large_payload_recovery_counter = 0</p>
<p>resize_large_payload_semaphore(1) # collapse to a single permit —</p>
<p># serialize large files, leave</p>
<p># TRANSFER_SEMAPHORE untouched</p>
<p>log.warning(f"[ThrottleMonitor] Throughput floor breach —
large-payload "</p>
<p>f"pool collapsed to 1 permit. Small-file pool ("</p>
<p>f"TRANSFER_SEMAPHORE) is NOT affected by this action.")</p>
<p># in _run_tick(), only when ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT is
True:</p>
<p>if triggered and ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT:</p>
<p>_on_throughput_floor_breach(project, tick_num)</p>
<p>elif not triggered and _large_payload_recovery_counter is not
None:</p>
<p>_large_payload_recovery_counter += 1</p>
<p>if _large_payload_recovery_counter &gt;=
SUSTAINED_RECOVERY_TICKS:</p>
<p># Resume the NORMAL Gate AIMD climb for the large-payload pool —</p>
<p># do not jump straight back to its pre-breach ceiling.</p>
<p>release_large_payload_semaphore_to_aimd_control()</p>
<p>_large_payload_recovery_counter = None</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Requeue and enforcement must both fail toward
caution, not toward silence</strong></p>
<p>Requeue has a hard attempt cap (MAX_RETRY_ATTEMPTS) and every requeue
logs at WARNING — the existing 4B.2 rule ("anything representing the
system protecting itself is WARNING, not DEBUG") applies here unchanged.
An unbounded retry loop on a permanently-broken file is worse than
today's silent drop.</p>
<p>A file that exhausts its retry budget must still be counted as a
genuine failure in success-rate accounting — do not let requeue quietly
inflate the measured success rate by hiding eventual failures inside a
retry loop that never terminates in a countable outcome.</p>
<p>Enforcement recovery must be the normal, gradual Gate climb — never
an instant restore to the pre-breach limit. Re-triggering the same
breach seconds after "recovering" is worse than staying degraded a
little longer.</p>
<p>Enforcement must never touch TRANSFER_SEMAPHORE (the small-file
pool). The entire reason 5C split the pools was to make this isolation
possible — routing a large-payload enforcement action back through
shared logic here would silently reintroduce the coupling the split was
built to remove.</p></td>
</tr>
</tbody>
</table>

5D.4 Tie-back to success criteria

Requeue directly targets "success rate must not drop" — files that
previously vanished silently now either recover (genuine success) or are
honestly counted as failed after real retries, never both hidden and
dropped. Targeted enforcement directly protects "small-file burst
throughput must not degrade" by construction, since it structurally
cannot touch the small-file pool.

*End of section. Deliverable: PENDING_RETRY_QUEUE exists with bounded,
backed-off retries and honest failure accounting;
ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT has a real, targeted,
gradually-recovering action defined and is ready to be enabled once 5E's
real fleet test passes (5F, step 6).*

Section 5E — Fleet Quota Realism & Genuine Real-Hardware Testing

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 5E — Fleet Quota Realism &amp; Genuine
Real-Hardware Testing</strong></p>
<p><strong>Work on this section alone.</strong> fleet_client.py,
calibration.py, tests/, CAUTION_REFERENCE.md.</p>
<p><strong>Goal of this section:</strong> Replace the guessed
Drive-quota and worker-footprint constants with self-calibrating values
grounded in Google's current documented limits, and actually run the
real multi-device fleet test that has never happened against the
corrected pool key.</p></td>
</tr>
</tbody>
</table>

5E.1 What is actually guessed, and why it can't just be hardcoded either

DEFAULT_QUOTA_TOKENS_MAX = 1000 and DEFAULT_QUOTA_REFILL_RATE = 5
tokens/sec in fleet_client.py stand in for Drive's real documented quota
— never replaced, per the code's own TODO comments.
AVG_WORKER_MB_FOOTPRINT_ESTIMATE = 50 (MB) in calibration.py is the same
situation for the admission gate's ceiling. Unlike BASELINE_MBPS_LARGE
(5C), these two cannot be derived purely from the GODS test log — the
audit confirmed that run never once hit a real 429/503 quota rejection,
so the log has zero evidence about where Drive's actual ceiling sits,
and it never profiled per-worker memory either.

5E.2 What Google's current documentation actually says (checked, not
assumed)

Google changed its Drive API quota model as of May 1, 2026. Projects
created on or after that date are subject to a new "quota units" model
rather than a flat request count, while projects that already used the
API between November 2025 and April 2026 keep their previously assigned
quotas for now. Projects on the older, pre-existing model have
historically been granted request-count quotas around 20,000 calls per
100 seconds, per user and per project — roughly 200 requests per second
— pending Google's wider rollout of the new model later in 2026.
Separately, for sustained bulk-write workloads specifically, Google's
own large-migration guidance recommends staying under about 3 write or
insert requests per second per account, and states this particular
ceiling cannot be raised by request.

The practical implication for MPSAS: which quota model any given
deployment's Google Cloud project falls under is not something the code
can determine in advance — it depends on when that specific project was
created, information MPSAS has no reliable way to introspect at runtime.
The Drive API does not expose a caller's own per-100-second rate ceiling
through a normal API call; the only ground truth available at runtime is
what Gate 3 already watches — the real 429/503 responses and their
headers. That was already the original guide's own principle (1.5: "read
the real quota headers, don't guess") — 5E extends it from Gate 3's
per-call check into the fleet-pool constants that seed it.

5E.3 Root-cause fix: seed conservatively, self-calibrate the real number

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># fleet_client.py — seed values now cite their source and are
explicitly</p>
<p># labeled as a starting point, not a final number.</p>
<p># Seeded from Google's documented legacy per-project ceiling
(~20,000</p>
<p># requests / 100s ≈ 200 req/s) as an UPPER bound never to be trusted
at</p>
<p># face value — MPSAS self-throttles far under this seed, and for
the</p>
<p># write-heavy upload path specifically, Google's own bulk-write
guidance</p>
<p># (~3 writes/sec/account, not raisable) is the tighter, more
relevant</p>
<p># constraint. Whichever model this deployment's project is actually
on,</p>
<p># real 429/503 headers (Gate 3) are authoritative over this seed.</p>
<p>SEED_QUOTA_TOKENS_MAX = 1000 # unchanged from today's placeholder
—</p>
<p># conservative is fine for a seed</p>
<p>SEED_QUOTA_REFILL_RATE = 3 # tokens/sec — aligned to the ~3</p>
<p># writes/sec/account bulk-write</p>
<p># guidance, not the looser per-100s figure</p>
<p>_self_calibrated_refill_rate = None # None until enough clean history
exists</p>
<p>def record_request_outcome(ok: bool, ts: float):</p>
<p>"""Called from wherever Gate 3 already observes 429/503 (no new
call</p>
<p>site — this hooks the existing authoritative check). Builds an</p>
<p>empirical picture of the safe cadence right up to the first real</p>
<p>rejection, rather than trusting either Google's docs or a copied</p>
<p>number, since neither reliably describes THIS project."""</p>
<p>...</p>
<p>def effective_refill_rate() -&gt; float:</p>
<p>"""Self-calibrated rate is only ever allowed to be MORE
conservative</p>
<p>than the seed until real history says otherwise — never the
reverse,</p>
<p>so a lucky quiet period can't quietly raise the ceiling past what</p>
<p>Google's own guidance recommends."""</p>
<p>if _self_calibrated_refill_rate is None:</p>
<p>return SEED_QUOTA_REFILL_RATE</p>
<p>return min(_self_calibrated_refill_rate, SEED_QUOTA_REFILL_RATE *
2)</p></td>
</tr>
</tbody>
</table>

5E.4 Root-cause fix for the worker-footprint guess

Replace the 50MB estimate with an actual one-time measurement during
calibration: spawn a small number of throwaway worker threads doing a
representative upload, sample process RSS before and after via psutil,
and divide the observed delta by the worker count.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># calibration.py</p>
<p>def measure_worker_footprint_mb(sample_workers: int = 4) -&gt; float
| None:</p>
<p>import psutil</p>
<p>proc = psutil.Process()</p>
<p>rss_before = proc.memory_info().rss / (1024 * 1024)</p>
<p># ... spawn sample_workers throwaway upload-shaped threads, run
briefly ...</p>
<p>rss_after = proc.memory_info().rss / (1024 * 1024)</p>
<p>delta = rss_after - rss_before</p>
<p>if delta &lt;= 0:</p>
<p>log.warning("[Calibration] Worker-footprint measurement was "</p>
<p>"non-positive — falling back to the 50MB estimate; "</p>
<p>"real measurement failed, not measured, this run.")</p>
<p>return None</p>
<p>per_worker_mb = delta / sample_workers</p>
<p>log.info(f"[Calibration] AVG_WORKER_MB_FOOTPRINT measured = "</p>
<p>f"{per_worker_mb:.1f}MB (from {sample_workers} sample workers)")</p>
<p>return per_worker_mb</p>
<p>AVG_WORKER_MB_FOOTPRINT = (measure_worker_footprint_mb()</p>
<p>or AVG_WORKER_MB_FOOTPRINT_ESTIMATE) # 50MB fallback,</p>
<p># logged either way</p></td>
</tr>
</tbody>
</table>

5E.5 The real-hardware fleet test — the gate that has never actually
been passed

The audit is explicit: the 8-test protocol has only run in
simulation/testbench; the one real two-device session predates the
v25.4E fleet-pool-key fix and does not count. No amount of repeating a
simulated run satisfies CAUTION_REFERENCE.md rule \#11. This section's
deliverable is not more code — it is running tests 6–8 for real.

| **Test**            | **What must actually happen**                                                                                  | **Evidence required**                                                                                                     |
|---------------------|----------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------|
| 6 — Thundering herd | 2–3 real separate devices/processes start together against the same Firebase project, corrected FLEET_POOL_KEY | Firebase Fleet/\<project\>/quota_tokens history shows a single shared pool being drawn down jointly, not per-device pools |
| 7 — Fault injection | Kill one real device mid-lease                                                                                 | Stale-lease reclaim observed in logs within 2×MONITOR_TICK_INTERVAL, tokens returned to the shared pool                   |
| 8 — Clock skew      | Offset one real device's clock                                                                                 | Global cooldown broadcast/receipt still honored correctly (server-timestamp based, per 3.4)                               |

"Checking Firebase for actual shared-pool evidence" is the bar — not
"did it appear to work." The pre-fix real two-device session passed
exactly that lower bar while each device was silently its own quota pool
of one; this is the specific failure mode 5E's real test must positively
rule out this time.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — Do not assume, ever, which quota model a
deployment's project is on</strong></p>
<p>Self-calibrate and always defer to Gate 3's live 429/503 headers as
authoritative over any hardcoded number — this was already the original
guide's principle (1.5) and 5E only extends it, never contradicts
it.</p>
<p>A self-calibrated refill rate must only ever become MORE conservative
relative to the seed until enough clean history accumulates — never let
a quiet period raise it past what Google's own bulk-write guidance
recommends.</p>
<p>A prior real two-device test passing is not evidence the fleet layer
works — it passed under the exact pool-key bug this section exists to
rule out. Do not let "we already tested this once" substitute for the
real 6-8 run against the corrected key; state this explicitly in the
updated CAUTION_REFERENCE.md (5F) so it cannot happen again.</p>
<p>Google's documented quota figures are current as of this guide's
writing (mid-2026) and are explicitly in transition — re-check
https://developers.google.com/workspace/drive/api/guides/limits before
relying on the specific numbers above in a future review; don't treat
this section's cited figures as permanently fixed.</p></td>
</tr>
</tbody>
</table>

5E.6 Tie-back to success criteria

A self-calibrating, conservatively-seeded quota system reduces the
chance of an unexpected 429/503-triggered global cooldown mid-burst,
which protects — rather than risks — the 9,000–11,000 files/hour
baseline. The real fleet test's pass/fail criteria (test 6–8's table
above) are unchanged from the original guide; only the evidence bar
(real Firebase state, not simulation) is new.

*End of section. Deliverable: fleet_client.py seeds its quota constants
from Google's current documented figures with an explicit
self-calibration path layered on top, calibration.py measures worker
footprint instead of guessing it, and tests 6–8 have actually run on
real hardware against the corrected FLEET_POOL_KEY with Firebase-state
evidence attached to the test log.*

Section 5F — Full Wire-Up, Canary Rollout & Consolidated Caution
Reference

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 5F — Full Wire-Up, Canary Rollout &amp;
Consolidated Caution Reference</strong></p>
<p><strong>Work on this section alone.</strong> throttle_monitor.py
(feature flags only — no new logic), VERSION, CHANGES_v25.5.md,
CAUTION_REFERENCE.md.</p>
<p><strong>Goal of this section:</strong> Turn 5A–5E on end-to-end, in
an order that can never silently regress the non-negotiable baseline,
then leave one consolidated, up-to-date caution list for whoever touches
this system next.</p></td>
</tr>
</tbody>
</table>

5F.1 Why shadow-mode-then-flip, not a big-bang switch

This guide's explicit instruction is full wiring, not another round of
formal-matrix-only testing — but "full wiring" and "blind" are not the
same thing. The rollout below uses shadow mode (compute and log what the
corrected system WOULD do, without yet acting on it) plus a genuine
re-run of the exact GODS + small-burst scenario already on file, so
every step has real evidence before it is allowed to affect production
traffic. This directly reuses the same scenario the audit already has
data for, rather than requiring a brand-new capture.

5F.2 Rollout sequence

| **Step** | **What**                                                                                                                                                                      | **Gate to proceed**                                                                                                                                         |
|----------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 1        | Ship 5A + 5B in shadow mode: recalibrate, compute corrected floors/ceilings and lane counts, log them — resize_transfer_semaphore() still consumes the OLD (pre-5A/5B) value. | New floor \< ceiling on every gate; new lane counts log as plausible numbers (not wildly off from the old accidental value)                                 |
| 2        | Re-run the exact GODS + small-file-burst scenario from the audit, still in shadow mode.                                                                                       | Shadow-computed decisions look sane against the same real conditions already on file                                                                        |
| 3        | Flip resize_transfer_semaphore() to consume the corrected Gate 4 (5A+5B live). Run tests 1–5 for REAL on ≥2 real hardware specs.                                              | All 5 pass on real hardware — this finally satisfies the original guide's own step 4, for real                                                              |
| 4        | Wire 5C (dedicated large-payload pool + real BASELINE_MBPS_LARGE) behind its own flag. Re-run tests 2 and 3 for real.                                                         | Huge-payload and mixed-workload tests both pass; small-file throughput from step 3 unchanged                                                                |
| 5        | Wire 5E's fleet-quota self-calibration. Run the genuine 2–3 real-device fleet test (6–8) against the corrected FLEET_POOL_KEY.                                                | Firebase state shows one real shared pool, not per-device pools — the hard gate; do not proceed without this                                                |
| 6        | Enable ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT with 5D's targeted, large-payload-only action.                                                                                     | Should rarely trigger once tuned; if it triggers constantly, investigate upstream before disabling the check (unchanged from the original guide's own rule) |
| 7        | Enable 5D's auto-requeue.                                                                                                                                                     | Requeued files either recover or are honestly counted as failed after exhausting retries — no silent drops, no silently inflated success rate               |
| 8        | Ship every section's debug-logging additions from day one.                                                                                                                    | Never add logging retroactively after an incident — unchanged from the original guide                                                                       |

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — A non-regression check runs before EVERY step
above, not just at the end</strong></p>
<p>Before advancing to the next step, re-verify: small-file burst
throughput still &gt;= 9,000 files/hour (trending toward/above 11,000);
success rate and chunk-hash accuracy unchanged or improved; huge
single-payload MB/s unchanged or improved versus the pre-5A
baseline.</p>
<p>Any regression at any step: revert that step's specific change and
fix it in the test harness first. Do not keep tuning live traffic, and
do not proceed to the next step with a known regression outstanding.</p>
<p>Step 5's real fleet test is a hard gate, not a soft one — per
CAUTION_REFERENCE.md rule #11, do not enable throughput-floor
enforcement (step 6) or ship this as done until step 5's real evidence
exists.</p></td>
</tr>
</tbody>
</table>

5F.3 Versioning

This work ships as v25.5, following the existing CHANGES_v25.x.md
convention (v25.1 gate contract, v25.2 calibration, v25.3 fleet layer,
v25.4A–E integration/testing/rollout). Bump VERSION and add
CHANGES_v25.5.md summarizing 5A–5F using the same format as the prior
CHANGES files — root cause, fix, and file(s) touched per entry — so a
future reader can trace exactly which audit finding each change closes.

5F.4 Consolidated caution reference (replaces CAUTION_REFERENCE.md)

Original 9 cautions (Sections 1–4, unchanged and still true) plus every
new caution introduced in 5A–5E, gathered in one place for quick
reference — the same convention the original guide used in its own
4.7/4C.2.

From Sections 1–4 (original guide, still true)

- No hand-picked performance ceiling, ever — tighten the safety-ceiling
  formula or the window rule instead.

- No absolute AIMD steps — every increase/decrease is relative to the
  device's own calibrated baseline.

- No single-sample decisions — every decrease requires the windowed,
  multi-signal check.

- No bypassing the fleet lease from a local gate — Gate 4 is always
  min(local, fleet_lease).

- No local device time for shared Firebase flags — server timestamps
  only.

- Don't treat the 9,000–11,000 files/hour baseline as a one-time target
  — it's a live floor, checked every tick.

- Don't calibrate while fleet-wide cooldown is active — numbers taken
  under contention under-provision the device until next restart.

- Don't blend the small-file baseline and the huge-payload baseline into
  one number — track them separately.

- When in doubt, decrease is always the safe direction; increase is the
  risky one — keep that asymmetry in any future refactor.

New from Section 5A — Calibration Correctness

- Never hardcode a floor fraction across gates — derive it from that
  gate's own decrease_factor via derive_floor(), or a future gate with a
  different decrease_factor gets a nonsensical floor again.

- Calibration blob size must track CHUNK_SIZE. If CHUNK_SIZE ever
  changes, treat it as a forced recalibration.

- Bounding MAX_CALIBRATION_TRIALS matters — more confidence costs
  startup time; do not raise it past a real device's boot budget without
  checking with whoever owns deployment timing.

New from Section 5B — Units & Lane Derivation

- Never feed a raw Mbps/MB/s number into a lane-count min() again —
  route every rate through rate_to_lanes() first, and keep the receiving
  variable's name explicit (e.g. local_limits_as_lane_counts) so a
  future edit that skips conversion looks wrong on sight.

- Recompute lanes every tick from the current gate reading — never cache
  a lane count from calibration time.

- target_seconds_per_chunk must always stay derived from
  latency_threshold_ms, never hand-picked per gate, or the lane formula
  and the AIMD failure threshold drift apart and start oscillating
  against each other.

- admission's raw value is intentionally excluded from rate_to_lanes() —
  it is already a count. Do not "fix" this later.

New from Section 5C — Large-Payload Lane & Real Baseline

- Never hardcode BASELINE_MBPS_LARGE from a single past run's numbers —
  always derive it fresh, per device, at calibration, with a
  rolling-baseline corroboration.

- TRANSFER_SEMAPHORE + LARGE_PAYLOAD_SEMAPHORE must never together
  exceed Gate 0's admission ceiling — reserve the large-payload share
  proportionally, never as an uncapped second pool.

- Still don't blend the files/hour and MB/s baselines into one number —
  the pool split must not quietly re-merge this.

New from Section 5D — Requeue & Targeted Enforcement

- Requeue needs a hard attempt cap and must log every requeue at WARNING
  — an unbounded retry loop on a permanently-broken file is worse than a
  silent drop.

- A file that exhausts its retry budget must still count as a genuine
  failure in success-rate accounting — never let requeue quietly inflate
  the measured success rate.

- Enforcement recovery must be the normal, gradual Gate climb — never an
  instant jump back to the pre-breach limit.

- Enforcement must never touch TRANSFER_SEMAPHORE (the small-file pool)
  — that isolation is the entire point of 5C's pool split.

New from Section 5E — Fleet Quota Realism & Real Testing

- Never assume which Drive quota model a deployment's project is on —
  self-calibrate and always defer to Gate 3's live 429/503 headers as
  authoritative over any hardcoded number.

- A self-calibrated refill rate may only become more conservative than
  its seed until enough clean history accumulates — never let a quiet
  period raise it past Google's own bulk-write guidance.

- A prior real two-device test passing is NOT evidence the fleet layer
  works if it predates the FLEET_POOL_KEY fix — do not let "we already
  tested this once" substitute for a real run against the corrected key.

- Google's documented Drive quota figures are in transition as of this
  writing — re-check the official limits page before relying on specific
  numbers in a future review.

New from Section 5F — Rollout

- A non-regression check (throughput, success rate, accuracy,
  huge-payload MB/s) runs before every rollout step, not just at the end
  — any regression reverts that step's specific change.

- Step 5's real fleet test is a hard gate — do not enable
  throughput-floor enforcement or call this rollout complete without it.

5F.5 Closing note

Keep this document, not just code comments, as the source of truth any
time a formula in 5A–5E changes — this was already the original guide's
closing instruction and remains the right practice here. The next
developer who touches this system should be able to read Sections 1
through 5F in order and understand not just what the code does, but why
each number in it is the number it is.

*End of section. Deliverable: v25.5 ships with 5A–5E fully wired
end-to-end (not shadow mode), the real fleet test passed and evidenced,
and CAUTION_REFERENCE.md replaced with the consolidated list above. End
of guide.*
