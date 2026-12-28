> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

MPSAS — Section 7 Developer Guide (Split Edition)

*Small-File Pool Concurrency Model — Root-Cause Fix (post-6C
real-hardware regression)*

*Companion to MPSAS_Dynamic_MultiGate_Developer_Guide.docx (1–3),
MPSAS_Section4_Split_Developer_Guide.docx,
MPSAS_Section5_RootCause_Developer_Guide.docx (5A–5F),
MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx,
MPSAS_Section5C_Split_Developer_Guide.docx (5C-i/5C-ii), and
MPSAS_Section6_Split_Developer_Guide.docx (6A/6B/6C). This guide exists
because the real-hardware run that 6A+6B+6C's own Section 3 mandated was
executed, and it failed 6B's own re-verification bar: gate4 stayed at
exactly 1 permit for all 61/61 ticks of a ~7-minute small-file-burst
run, dropping realized throughput to ~1,455 files/hour against the
9,000–11,000 non-negotiable baseline. 6A and 6B are confirmed working as
designed — the estimator no longer freezes on a stale bootstrap, and
both transfer directions now feed the correct Gate. The defect this
guide fixes sits one layer further upstream, in 5B-ii territory: the*

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>A dependency note before you start — read this
first</strong></p>
<p>6A/6B/6C are <strong>not</strong> being reopened or distrusted by
this guide — their own tests and their own real-hardware evidence (p95
moving, bandwidth Gate accumulating real samples) confirm they did
exactly what they were built to do. What they did was remove the
<strong>noise</strong> that used to occasionally mask this bug. With
clean inputs, bdp_lanes() now returns an accurate answer to a question
the small-file pool never should have been asking it in the first place.
This guide does not touch gate.py's estimator, 6B's probe, or 6C's retry
logic — all three stay exactly as shipped. It only changes <strong>which
number</strong> throttle_monitor.py reads to size the small-file
pool.</p>
<p>Do not begin 5D or re-run the 5C-i Closure Checklist until 7A ships
and test #1 (small-file baseline) is re-verified on real reference
hardware showing gate4 climbing <strong>well past 1</strong> within the
AIMD window's normal cadence — the same bar 6A/6B/6C already set for
themselves.</p></td>
</tr>
</tbody>
</table>

1\. Why this guide exists (root cause, in one paragraph)

gate.bdp_lanes() (introduced 5B-ii, reused by 5C-i for both pools)
implements Little's Law over BYTES: lanes = throughput_bytes_per_sec ×
p95_latency_seconds ÷ CHUNK_SIZE. That is the mathematically correct way
to size how many chunks must be in flight to keep ONE continuous pipe
saturated — the right question for LARGE_PAYLOAD_SEMAPHORE. It is the
wrong question for TRANSFER_SEMAPHORE, whose job is parallelizing many
independent small files, each dominated by fixed per-file overhead
(hash, Firebase atomic write, round trip), not by bytes-in-flight. On
real reference hardware with an ordinary (not enterprise) upload
bandwidth of ~6–17 Mbps and an accurate p95 of ~2–6.6s (6A/6B working
correctly), bdp_lanes() legitimately computes under 1.0 lane for a 10 MB
CHUNK_SIZE on every tick — not a bug in the formula's arithmetic, a bug
in applying that formula to this pool at all. Because concurrency is
capped at 1, chunks never queue, so the measured latency looks clean,
which keeps confirming “you don't need more than 1” — a closed feedback
loop that cannot discover capacity it is never permitted to try.

Root defect, stated generally, for the consolidated caution list this
guide feeds into 5F: Little's Law (L = λ × W) is only as correct as the
“item” you plug into it. Sizing concurrency for many small, independent
units of work by measuring bytes-in-flight for one continuous stream
will floor at the same wrong answer no matter how accurate the
byte/latency inputs become — the fix is changing the unit of
measurement, not re-tuning the formula's constants. This is the same
class of error control theory calls a biased feedback loop: a sensor
reading taken from inside a system that is itself capped by the actuator
it's meant to inform cannot see past that cap, by construction.

2\. Sub-section map

Three independently workable sub-sections, same “small file list, one
clear goal” shape as every prior split. Each fits a single Claude Free
session.

*Work order: 7A, then 7B (7B repurposes bandwidth/disk_io's role, which
only makes sense once 7A stops asking them for a lane count). 7C is
independent polish and can ship any time after 7A.*

| **\#** | **Sub-section**                               | **Covers**                                                                                                                                                              | **Files to have open**                                                     | **Depends on**                                                   |
|--------|-----------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------|------------------------------------------------------------------|
| 7A     | AIMD-Driven Small-Pool Sizing                 | Retire bdp_lanes() as the source of TRANSFER_SEMAPHORE's size; drive it from each gate's own AIMD current_limit instead                                                 | sync_engine/throttle_monitor.py, sync_engine/gate.py (read-only reference) | None — build first, foundational                                 |
| 7B     | Bandwidth/Disk_io as Brakes, Not Meters       | Repurpose the bandwidth/disk_io gates' rate readings as a decrease-only safety check on the small pool, not the positive source of its size                             | sync_engine/throttle_monitor.py, sync_engine/gate.py                       | 7A (only meaningful once 7A stops reading bdp_lanes() for gate4) |
| 7C     | Exploratory Headroom Probe (anti-endogeneity) | Let the small pool occasionally try above its current AIMD ceiling on purpose, so a capped pool can still discover real headroom instead of only confirming its own cap | sync_engine/throttle_monitor.py, sync_engine/config.py                     | 7A + 7B                                                          |

SECTION 7A — AIMD-Driven Small-Pool Sizing

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>Work on this section alone</strong></p>
<p>Files to have open: sync_engine/throttle_monitor.py (primary edit),
sync_engine/gate.py (read-only reference for the existing
evaluate()/current_limit AIMD machinery — do not modify).</p>
<p><strong>Goal of this section:</strong> Stop sizing TRANSFER_SEMAPHORE
from bdp_lanes(). Size it from the admission/bandwidth/disk_io gates'
own already-existing AIMD current_limit values — the same
explore-and-converge mechanism that already proved itself climbing 4→16
on real hardware for Gate:admission in the v25.4E audit. This is the
only sub-section that changes what number gate4 is derived from for the
small pool; 7B and 7C build on top of it without changing 7A
further.</p></td>
</tr>
</tbody>
</table>

7A.1 — What is actually broken

throttle_monitor.py's \_run_tick() computes the small pool's target the
same way 5B-ii specified for the large pool:

lanes = bdp_lanes(throughput_bytes_per_sec, p95_latency_seconds,
CHUNK_SIZE)

gate4 = min(admission_lanes, bandwidth_lanes, disk_io_lanes)

Every gate in this codebase (gate.py, 2.2/2.5) already runs a full AIMD
loop — record_sample(), evaluate(), a rolling window, an anti-thrash
two-signal decrease rule, and a current_limit that grows additively on
clean windows and shrinks multiplicatively on trouble. Gate:admission
uses its own current_limit directly and it works — confirmed climbing
4.0 → 16.0 with zero decreases on real hardware (v25.4E). Gate:bandwidth
and Gate:disk_io run the identical AIMD machinery internally (evaluate()
updates current_limit for every gate, unconditionally) — but
throttle_monitor.py never reads it for them. It discards their
current_limit and computes a second, parallel, passive number
(bdp_lanes()) instead, then uses that number — not the AIMD result — to
cap the small pool. Two sizing systems exist side by side; only one of
them has ever been shown to climb past a cold start on real hardware.

7A.2 — Root-cause fix: read the AIMD result that already exists, stop
computing a second one

Change gate4's small-pool derivation from a bytes-based calculation to a
direct read of each contributing gate's own current_limit — the exact
number each gate's AIMD loop already converged on:

def \_derive_small_pool_target(admission_gate, bandwidth_gate,
disk_io_gate) -\> int:

"""AIMD-driven small-pool sizing (7A). Replaces the bdp_lanes()-based

derivation for TRANSFER_SEMAPHORE only — LARGE_PAYLOAD_SEMAPHORE is

UNCHANGED and still calls bdp_lanes() per 5B-ii/5C-i.

Each gate's current_limit is already the output of its own AIMD

evaluate() loop (guide 2.5) — additive-increase on clean windows,

multiplicative-decrease on failures/high-latency, floor-clamped at 1.

This function does not compute anything new; it reads three numbers

that already exist and takes their minimum, matching the existing

gate4 = min(...) contract everywhere else in this codebase.

"""

return int(min(

admission_gate.current_limit,

bandwidth_gate.current_limit,

disk_io_gate.current_limit,

))

Call site change in \_run_tick():

\# BEFORE (7A removes this for the small pool only):

\# lanes = bdp_lanes(throughput_bytes_per_sec, p95_latency_seconds,
CHUNK_SIZE)

\# gate4 = min(admission_lanes, bandwidth_lanes, disk_io_lanes)

\# AFTER:

gate4 = \_derive_small_pool_target(

LOCAL_GATES\["admission"\], LOCAL_GATES\["bandwidth"\],
LOCAL_GATES\["disk_io"\]

)

7A.3 — Why this is provably correct, not just plausible

- Little's Law is still being honored — just on the correct item. AIMD's
  current_limit is itself a live estimate of “how many concurrent units
  this resource can sustain,” discovered by probing, which is exactly
  what Little's Law over FILES (lanes_needed = target_files_per_second ×
  avg_file_completion_seconds) would converge to — AIMD finds that
  number empirically instead of requiring a second explicit formula.

- No new estimator, no new failure mode. current_limit already exists on
  every gate, is already updated on every evaluate() call, and is
  already covered by test_gate_section2.py's 9/9 passing suite. 7A adds
  zero new state to gate.py.

- Breaks the feedback-loop contamination. Because current_limit is
  driven by additive increase on clean windows — it grows even while at
  the floor, as long as recent chunks succeeded — the small pool is no
  longer structurally prevented from discovering headroom the way a
  passive bdp_lanes() reading was. This is precisely why Gate:admission
  climbed 4→16 on real hardware while bandwidth/disk_io
  (bdp_lanes()-driven) stayed pinned.

- No regression on the large pool. LARGE_PAYLOAD_SEMAPHORE's derivation
  in \_derive_large_payload_pool_target() is untouched — bdp_lanes()
  remains exactly right there, because a huge single payload genuinely
  is one continuous pipe to keep saturated.

- Matches guide 1.2's own existing asymmetry rule (“decrease is always
  the safe direction; increase is the risky one”) — AIMD's
  multiplicative decrease still fires immediately on real failures/high
  latency; this fix only changes how the pool grows, not how it protects
  itself.

7A.4 — Existing safety rails — unchanged

- Never resize a semaphore to 0 permits — the floor-at-1 rule in
  state.py's resize functions is untouched.

- Gate 0's admission ceiling and 5C-i's proportional cap
  (small_share_ceiling/large_share_ceiling) are unchanged and still sit
  downstream of whatever gate4 value 7A produces.

- Fleet-lease (“Gate 4 always min(local, fleet_lease)”) is unchanged.

7A.5 — Tests required before this ships

| **\#** | **Test**                                            | **Passes if**                                                                                                                                                                                                                                       |
|--------|-----------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 1      | AIMD-derived gate4 climbs on a clean small-file run | With admission/bandwidth/disk_io all reporting clean windows, gate4 (small pool) climbs past 1 within the AIMD window's normal additive-increase cadence — mirrors the existing Gate:admission 4→16 climb, now for the pool that actually needed it |
| 2      | No regression to the large pool                     | \_derive_large_payload_pool_target() output is byte-for-byte identical before/after 7A for identical inputs — confirms 7A touches only the small-pool call site                                                                                     |
| 3      | Decrease path still fires                           | Injecting failures/high latency into bandwidth or disk_io still pulls gate4 (small pool) down within one evaluate() cycle — confirms AIMD's existing safety behavior transfers unchanged                                                            |
| 4      | Reference-hardware regression, end to end           | Re-running the exact small-file-burst scenario that produced gate4=1 for 61/61 ticks (this guide's motivating log) now shows gate4 climbing past 1 within the AIMD window's normal cadence                                                          |

*No regressions expected: tests_gate_section2.py (9/9),
test_units_section5b_ii.py (16/16), test_pool_split_section5c_i.py
(18/18), and all Section 6 suites should pass unchanged — 7A does not
modify gate.py, bdp_lanes(), or any Section 6 file.*

Deliverable — 7A

TRANSFER_SEMAPHORE (small-file pool) is sized from
admission/bandwidth/disk_io's own AIMD current_limit values via min(),
not from bdp_lanes(). LARGE_PAYLOAD_SEMAPHORE is completely unchanged
and still uses bdp_lanes() per 5B-ii/5C-i. Test \#1 (small-file
baseline) is re-verified on real reference hardware showing gate4
climbing past 1 before 7B begins.

SECTION 7B — Bandwidth/Disk_io as Brakes, Not Meters

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>Work on this section alone</strong></p>
<p>Files to have open: sync_engine/throttle_monitor.py,
sync_engine/gate.py (read-only reference for evaluate()'s existing
anti-thrash decrease rule).</p>
<p><strong>Goal of this section:</strong> 7A already stopped reading
bdp_lanes() as the small pool's positive size. 7B makes that change
coherent end-to-end: bandwidth/disk_io's raw rate/latency readings still
matter for the small pool — as a veto, not a target — exactly the way
guide 2.5's anti-thrash rule already treats them for every gate's own
decrease decision.</p></td>
</tr>
</tbody>
</table>

7B.1 — What is actually broken

Before 7A, bandwidth/disk_io's bdp_lanes() output was the small pool's
entire positive ceiling — a byte-flow number standing in for “how many
files can run at once.” After 7A, admission/bandwidth/disk_io's
current_limit values jointly drive gate4 via min(). That's correct, but
it re-introduces a subtler version of the same unit mismatch one level
down: bandwidth/disk_io's AIMD windows still evaluate “clean” or
“trouble” using guide 2.5's byte-oriented signals (failures, p95 vs
latency_threshold_ms) tuned around large-payload-style traffic. Left
unexamined, a bandwidth/disk_io gate that's overly conservative for
small-file traffic could still artificially cap the min() even after 7A,
just less catastrophically than a straight bdp_lanes() floor.

7B.2 — Root-cause fix: split the role, not just the number

Keep exactly one authority for the small pool's positive size —
admission's own current_limit, since admission is the gate actually
calibrated against files/hour (guide 2.3's admission ceiling table).
Demote bandwidth and disk_io to veto-only inputs: they can only pull
gate4 down (their existing multiplicative-decrease behavior, unchanged),
never independently cap it upward past what admission has already earned
through its own clean AIMD windows.

def \_derive_small_pool_target(admission_gate, bandwidth_gate,
disk_io_gate) -\> int:

"""7B: admission.current_limit is the sole positive source — it is

the only one of the three gates actually calibrated against the

files/hour baseline (guide 2.3). bandwidth/disk_io act as vetoes

only: their own AIMD decrease behavior (guide 2.5) already fires on

real failures/latency and pulls their current_limit down; we honor

that pull-down without letting their independent ceiling replace

admission's own converged number on a clean run.

"""

target = admission_gate.current_limit

for veto_gate in (bandwidth_gate, disk_io_gate):

if veto_gate.in_decrease_state(): \# guide 2.5's existing signal

target = min(target, veto_gate.current_limit)

return int(target)

in_decrease_state() is not new logic — it is a one-line accessor
exposing the same failures≥​2 / p95\>threshold condition evaluate()
already computes internally on every tick (guide 2.5). This sub-section
adds the accessor; it does not change the condition itself.

7B.3 — Why this is correct, not a loophole

- guide 2.5's own anti-thrash rule already treats “clean” and “trouble”
  asymmetrically — 7B applies that same asymmetry across gates, not just
  within one gate's own history.

- A genuinely saturated network or disk still caps the small pool
  immediately — in_decrease_state() fires on the same real signals
  (failures, high p95) that already trigger a decrease today. Nothing
  about real backpressure is weakened.

- A quiet, healthy bandwidth/disk_io gate (the common case on real
  hardware, per the 6A/6B log evidence) no longer silently substitutes
  its own byte-oriented ceiling for admission's files-oriented one on a
  run where nothing is actually wrong.

7B.4 — Tests required before this ships

| **\#** | **Test**                                 | **Passes if**                                                                                                                                                                            |
|--------|------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 1      | Clean run — admission alone drives gate4 | With bandwidth/disk_io both in clean (non-decrease) state, gate4 (small pool) equals admission.current_limit exactly, regardless of bandwidth/disk_io's own current_limit value          |
| 2      | Real bandwidth trouble still vetoes      | Forcing bandwidth_gate.in_decrease_state()=True caps gate4 at bandwidth's current_limit even while admission is healthy                                                                  |
| 3      | Real disk trouble still vetoes           | Symmetric case for disk_io                                                                                                                                                               |
| 4      | No double-counting with 7A               | \_derive_small_pool_target()'s output with both veto gates clean matches admission.current_limit to the integer — confirms 7B is a refinement of 7A's min(), not a parallel third system |

Deliverable — 7B

bandwidth and disk_io gates influence the small pool only through their
existing, unchanged AIMD decrease behavior. admission.current_limit —
the only gate actually calibrated against the files/hour baseline — is
the small pool's sole positive ceiling on a clean run.

SECTION 7C — Exploratory Headroom Probe (anti-endogeneity)

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>Work on this section alone</strong></p>
<p>Files to have open: sync_engine/throttle_monitor.py,
sync_engine/config.py. Depends on 7A + 7B shipping first.</p>
<p><strong>Goal of this section:</strong> Even with 7A/7B in place, a
pool sitting at a low current_limit only grows when its existing traffic
happens to look clean — additive increase still needs attempted volume
to react to. A pool that never gets more than 1 file's worth of
concurrent traffic could, in principle, still under-explore. 7C closes
that residual gap the same way TCP slow-start and 6B's own keepalive
probe already do elsewhere in this codebase: deliberately try above the
current ceiling on a bounded, low-cost schedule, rather than only ever
reacting to whatever volume already arrived.</p></td>
</tr>
</tbody>
</table>

7C.1 — What is actually broken (residual risk, not the primary bug)

This is the deeper version of the feedback-loop problem named in §1: a
gate's AIMD current_limit only grows when recent windows are clean AND
full — on a very low-traffic device it could take longer to accumulate a
full clean window than a busier device, mirroring (at a smaller scale)
the exact self-confirming trap 7A already fixed for the common case.
7A/7B fix the observed real-hardware failure; 7C is the guide's own
belt-and-suspenders closure of the same underlying pattern, matching
6B's own precedent (“a Gate with no bound on how stale its live data can
get is not actually live”) applied to concurrency headroom instead of
latency data.

7C.2 — Root-cause fix: a bounded, scheduled over-commit probe

\# config.py — new constants

SMALL_POOL_PROBE_MULTIPLIER = 2 \# try double the current ceiling,
capped below

SMALL_POOL_PROBE_INTERVAL_TICKS = 12 \# how often to attempt a probe
(~60s @ 5s ticks)

SMALL_POOL_PROBE_MAX_ABS = 32 \# absolute cap on any single probe's size

\# throttle_monitor.py — inside \_run_tick(), after
\_derive_small_pool_target()

if tick_num % SMALL_POOL_PROBE_INTERVAL_TICKS == 0 and not
cooldown_active:

probe_target = min(

gate4_small \* SMALL_POOL_PROBE_MULTIPLIER,

SMALL_POOL_PROBE_MAX_ABS,

small_share_ceiling, \# 5C-i's proportional cap is still the hard wall

)

log.info(f"\[ThrottleMonitor\] small-pool headroom probe: "

f"{gate4_small} -\> {probe_target} for this tick only")

gate4_small = probe_target

\# NOTE: this is a single-tick trial, not a persisted increase —
admission's

\# own AIMD evaluate() on the NEXT tick is what decides whether the
extra

\# concurrency was clean and deserves to become the new current_limit.

The probe never bypasses 5C-i's proportional cap or the fleet lease — it
only ever tries a value the pool could legitimately reach on its own,
sooner. If the probed concurrency causes real trouble, guide 2.5's
existing multiplicative-decrease fires on the very next evaluate()
exactly as it would for organically-arrived traffic — the probe has no
special protection.

7C.3 — Why this closes the loop, provably

- Mirrors TCP slow-start's own logic (try more, observe, only keep it if
  it was clean) — the same justification 6A's changelog already cites
  for this codebase's estimator design.

- Mirrors 6B's own precedent exactly: a scheduled, bounded,
  semaphore-exempt-in-spirit probe that fires only on a fixed interval,
  capped in size, and reuses existing decrease machinery for safety — no
  new safety model is introduced.

- Bounded blast radius: SMALL_POOL_PROBE_MAX_ABS and small_share_ceiling
  both hard-cap the probe; a bad probe costs at most one tick's worth of
  extra concurrency, not a runaway climb.

7C.4 — Tests required before this ships

| **\#** | **Test**                                 | **Passes if**                                                                                                                                                          |
|--------|------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 1      | Probe fires on schedule only             | No probe on ticks where tick_num % SMALL_POOL_PROBE_INTERVAL_TICKS != 0; fires exactly on the scheduled tick otherwise                                                 |
| 2      | Probe never exceeds the proportional cap | probe_target is clamped at small_share_ceiling even when the multiplier/abs cap would suggest a higher value                                                           |
| 3      | Clean probe becomes the new baseline     | A probe tick with clean results is followed by admission's evaluate() raising current_limit toward the probed value on the next tick                                   |
| 4      | Dirty probe reverts immediately          | A probe tick with injected failures triggers the existing multiplicative decrease on the very next evaluate() — no special-cased leniency for probe-originated trouble |

Deliverable — 7C

The small pool periodically tries a bounded amount of extra concurrency
on a fixed schedule, discovers real headroom sooner on low-traffic
devices, and reverts through the existing AIMD decrease path exactly
like organic trouble would. Optional but recommended before signing off
7 as fully closed.

3\. Real-hardware re-verification (non-negotiable, same standard as
5B-ii §3 / 6A–6C §3)

This guide is not complete on in-process test suites alone — same rule
as every prior sub-section in this series. After 7A (+7B, +7C) ship:

- Re-run the 5C-i Closure Checklist's test \#1 (small-file baseline)
  untouched and confirm gate4 climbs past 1 within the AIMD window's
  normal cadence — the same bar 6A/6B/6C set for themselves, now
  actually met.

- Grep the fresh log to confirm realized throughput lands back inside
  the 9,000–11,000 files/hour band, not the ~1,455 files/hour measured
  on the run that motivated this guide.

- Confirm LARGE_PAYLOAD_SEMAPHORE's behavior is byte-for-byte unchanged
  from the pre-7A run — 7A/7B/7C touch only the small-pool derivation.

- Re-run the mixed scenario (small burst + concurrent large payload) and
  confirm test \#3's pass condition (5B-ii §3) still holds: neither pool
  starves the other, and both 100%-success and 100%-checksum
  requirements hold simultaneously.

- Only then re-run the original 5C-i Closure Checklist end-to-end for
  the 9,000–11,000 files/hour sign-off, and only then consider starting
  5D.

4\. Consolidated cautions from this guide (add to 5F)

- Little's Law is only as correct as the item you plug into it — sizing
  many-small-independent-units concurrency from a bytes-in-flight
  calculation will floor at the wrong answer no matter how accurate the
  byte/latency inputs become. Check what “item” a Little's-Law-style
  formula is actually counting before reusing it for a new pool. (7A)

- A concurrency estimate produced by a system that is itself capped by
  that same estimate cannot discover capacity beyond the cap — this is a
  biased feedback loop, not a converged truth. Any “let's just measure
  it live” design needs an explicit way to probe past its own current
  ceiling, or it will self-confirm forever. (7A, 7C)

- When two independently-calibrated gates could each plausibly cap a
  pool, decide up front which one is the actual source of truth for that
  pool's baseline and demote the others to veto-only — don't let an
  unrelated gate's independent ceiling silently override the one that's
  actually calibrated for the job. (7B)

- A bounded, scheduled, semaphore-respecting exploratory probe
  (mirroring 6B's keepalive probe and TCP slow-start) is the standard
  closure for “a passive estimator can't see past its own cap” — reuse
  this pattern rather than inventing a new one each time it recurs. (7C)

- Do not retune CHUNK_SIZE, add a second hand-picked constant, or raise
  the floor-at-1 rule as a workaround for a pool that floors at 1 — as
  5B-ii's own caution already says, investigate why the live inputs
  produce a low value, and check whether the formula itself is the wrong
  tool for that pool before touching any constant. (7A, carried forward
  from 5B-ii)

Files this guide's sub-sections need

Upload only the sub-section you are working on — same discipline as
every other split guide in this series.

| **File**                                | **Role**                                                                                                                                                                                                 |
|-----------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| sync_engine/throttle_monitor.py         | Primary edit across 7A/7B/7C — \_derive_small_pool_target() is added in 7A and refined in 7B; the headroom probe is added in 7C's \_run_tick(). \_derive_large_payload_pool_target() is never touched.   |
| sync_engine/gate.py                     | Read-only reference for 7A/7B — confirms current_limit and the anti-thrash decrease condition already exist; 7B adds a one-line in_decrease_state() accessor exposing logic evaluate() already computes. |
| sync_engine/config.py                   | 7C only — new SMALL_POOL_PROBE\_\* constants.                                                                                                                                                            |
| sync_engine/state.py                    | Read-only reference — resize_transfer_semaphore()/resize_large_payload_semaphore() and the floor-at-1 rule are unchanged by this entire guide.                                                           |
| tests/test_throttle_monitor_section7.py | New — covers 7A.5/7B.4/7C.4's test tables above.                                                                                                                                                         |
| CHANGES_v25.6A.md / 6B.md / 6C.md       | Read-only reference — confirms which files/lines this guide must NOT modify (gate.py's estimator, sync_ops.py/apply_ops.py's directional reporting, apply_ops.py's retry logic).                         |

*End of guide. Deliverable: TRANSFER_SEMAPHORE is sized from
admission/bandwidth/disk_io's own existing AIMD current_limit values
(7A), with bandwidth/disk_io demoted to veto-only inputs (7B) and an
optional bounded headroom probe closing the residual self-confirmation
gap (7C). LARGE_PAYLOAD_SEMAPHORE and every Section 6 fix (estimator,
direction-agnostic instrumentation, bounded retry) are completely
unchanged. Real-hardware re-verification shows gate4 climbing past 1 and
realized throughput back inside the 9,000–11,000 files/hour band before
5C is considered closed and 5D begins.*
