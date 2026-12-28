> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS — Section 6 Developer Guide (Split Edition)**

*Estimator Robustness, Direction-Agnostic Instrumentation & Bounded
Retry — Real-Hardware Regression Fix (post-5C-i)*

*Companion to MPSAS_Dynamic_MultiGate_Developer_Guide.docx (Sections
1–3), MPSAS_Section4_Split_Developer_Guide.docx,
MPSAS_Section5_RootCause_Developer_Guide.docx (5A–5F),
MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx, and
MPSAS_Section5C_Split_Developer_Guide.docx (5C-i/5C-ii). This guide
exists because the real-hardware retest mandated by the 5C-i Closure
Checklist did not pass: gate4 stayed floored at 1 permit for an entire
~19-minute session on real reference hardware, and a second, independent
defect caused an unbounded retry loop on a chunk whose local target had
gone missing. Both are root-caused below to exact lines in gate.py,
throttle_monitor.py, sync_ops.py, and apply_ops.py — not to the 5C-i
pool-split logic the Closure Checklist's own triage would have pointed
you toward.*

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>A dependency note before you start — read this
first</strong></p>
<p>5C is NOT closed. Do not begin 5D until 6A/6B/6C below all ship and
test #1 (small-file baseline) passes cleanly on real hardware, untouched
mid-run. The original 5C-i Closure Checklist's decision tree ('if fail,
tune LARGE_PAYLOAD_POOL_RESERVE_PCT — pool-split logic not suspected')
does not apply to this failure — the defect is upstream, in the
bandwidth Gate's live-estimator plumbing (5B-ii territory), not in
5C-i's proportional cap. Re-run the Closure Checklist itself only after
6A+6B ship.</p></td>
</tr>
</tbody>
</table>

1\. Why this guide exists (root cause, in one paragraph)

gate.py's evaluate() only publishes a live p95 latency once its
20-sample window is completely full — before that,
current_p95_latency_seconds() falls back 100% to the one-time
calibration bootstrap value, with zero partial credit even at 19/20
samples (gate.py:421-433, 373-386). On the reference-hardware run, the
bandwidth Gate received only 4 record_sample() calls across the entire
~19-minute session — because throttle_monitor.py's own documented
'JUDGMENT CALL 2' (throttle_monitor.py:61-67) routes 100% of upload
chunks into the bandwidth Gate and 100% of download chunks into the
disk_io Gate, and this session's real workload was almost entirely
downloads. The window never filled, current_p95_latency_seconds() never
left the calibration seed (6.063s, matched to the exact decimal from
tick 1 to the last tick logged), bdp_lanes() stayed pinned near 0.635,
and throttle_monitor.py:699's gate4 = min(admission_lanes,
bandwidth_lanes, disk_io_lanes) let that one frozen, stale gate cap the
entire small-file pool at 1 permit regardless of how healthy disk_io
(499 real samples) was. A second, independent bug in apply_ops.py's
download_worker has no bound on retries against a chunk whose local file
has disappeared, so it retried burst_000070.bin every 1-2 seconds for 7+
minutes straight through the concurrent large-payload test.

Root defect, stated generally, for the consolidated caution list this
guide feeds into 5F: any live-estimator design that requires a fixed
sample quota before it will trust real data at all — instead of blending
real data in continuously and with fading influence from its own seed —
will get stuck exactly the way TCP's earliest, pre-1988 RTT estimators
did, for the identical mathematical reason. This guide fixes that with
the same fix TCP adopted (Jacobson–Karels EWMA), plus closes the
sample-starvation and unbounded-retry gaps that let the estimator bug
actually manifest on this hardware.

2\. Sub-section map

Three independently workable sub-sections, same 'small file list, one
clear goal' shape as every other Section 4/5 split. Each is sized to fit
a single Claude Free session.

| **\#** | **Sub-section**                                   | **Covers**                                                                                   | **Files to have open**                                                | **Depends on**                                |
|--------|---------------------------------------------------|----------------------------------------------------------------------------------------------|-----------------------------------------------------------------------|-----------------------------------------------|
| 6A     | EWMA Confidence-Weighted P95 Estimator            | Replace the all-or-nothing 20-sample gate on live p95 with a continuously-blending estimator | sync_engine/gate.py                                                   | None — build first, foundational              |
| 6B     | Direction-Agnostic Instrumentation & Active Probe | Fix JUDGMENT CALL 2's directional blind spot; add a scheduled keepalive probe                | sync_engine/sync_ops.py, apply_ops.py, throttle_monitor.py, config.py | 6A (consumes the new blended estimator)       |
| 6C     | Bounded Retry / Circuit Breaker                   | Stop the unbounded retry loop on a permanently-missing local chunk target                    | sync_engine/apply_ops.py, config.py                                   | None — independent, no shared code with 6A/6B |

Work order: 6A, then 6B (6B reads current_p95_latency_seconds(), so it
needs 6A's new behavior in place first). 6C has zero code overlap with
6A/6B and can be done in any order relative to them — sequenced last
here purely for pacing, not dependency.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 6A — EWMA Confidence-Weighted P95
Estimator</strong></p>
<p>Work on this section alone. Files to have open:
sync_engine/gate.py.</p>
<p>Goal: replace current_p95_latency_seconds()'s step-function handover
(0% trust below 20 samples, 100% trust at 20) with a
continuously-blending estimator that is mathematically guaranteed to
converge and never gets stuck, regardless of how many samples ever
arrive.</p></td>
</tr>
</tbody>
</table>

6A.1 — What is actually broken

gate.py's evaluate() (lines 421-433) only assigns self.p95_latency_ms
after the window-not-full early return. A gate sitting at 4/20, 15/20,
even 19/20 real samples contributes zero live information to
current_p95_latency_seconds() — it is indistinguishable from a gate with
0/20 samples. This is a discontinuous, all-or-nothing gate on trust, not
a gradual one, and it has no guarantee of ever being satisfied: nothing
in the design bounds how long a gate can go without reaching 20 samples.
This exact class of bug — an estimator that withholds all real data
until an arbitrary quota is met — is the same failure mode early
(pre-1988) TCP RTT estimators had, and it is why Jacobson & Karels' 1988
fix (RFC 6298's ancestor) replaced quota-gated estimation with an
exponentially-weighted moving average that blends every sample in
immediately, with the old estimate's influence decaying geometrically
rather than falling off a cliff.

6A.2 — Root-cause fix: geometric blending, not a quota gate

Two new pieces of per-gate state, added in \_\_init\_\_ alongside the
existing bootstrap fields:

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p>self.ewma_p95_seconds = None # live EWMA estimate, updated every
record_sample()</p>
<p>self.ewma_alpha = ewma_alpha # smoothing factor, default 0.15 (see
6A.3 for the derivation)</p>
<p>self.samples_seen = 0 # total record_sample() calls ever, NOT bounded
by window maxlen</p></td>
</tr>
</tbody>
</table>

record_sample() gains one unconditional block (runs on every call,
independent of window fullness):

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p>def record_sample(self, ok: bool, latency_ms: float) -&gt;
None:</p>
<p>self.window.append((bool(ok), float(latency_ms)))</p>
<p>self.samples_seen += 1</p>
<p>sample_seconds = latency_ms / 1000.0</p>
<p>if self.ewma_p95_seconds is None:</p>
<p>self.ewma_p95_seconds = sample_seconds # first-ever sample seeds the
EWMA directly</p>
<p>else:</p>
<p>self.ewma_p95_seconds += self.ewma_alpha * (sample_seconds -
self.ewma_p95_seconds)</p>
<p>log.debug(f"[Gate:{self.name}] record_sample(ok={ok},
latency_ms={latency_ms:.1f}) "</p>
<p>f"— window {len(self.window)}/{self.window.maxlen}, "</p>
<p>f"ewma_p95_seconds={self.ewma_p95_seconds:.3f}
(n={self.samples_seen})")</p></td>
</tr>
</tbody>
</table>

current_p95_latency_seconds() is replaced entirely — this is the
surgical part, and it changes nothing else about evaluate()'s own AIMD
window logic (2.5's 'hold steady until window full' rule for
increase/decrease decisions is untouched; this fix only changes what
bdp_lanes() callers read):

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p>def current_p95_latency_seconds(self):</p>
<p>"""Geometrically-blended estimate: the calibration bootstrap
seed's</p>
<p>influence decays as (1 - ewma_alpha) ** samples_seen — never a
cliff,</p>
<p>always converging, well-defined at every sample count from 0
onward.</p>
<p>Matches the Jacobson-Karels SRTT convergence guarantee (6A.3)."""</p>
<p>if self.window and len(self.window) == self.window.maxlen:</p>
<p># Full window available — use the exact rolling percentile, the</p>
<p># highest-fidelity reading there is. Unchanged from 5B-ii.</p>
<p>return self.p95_latency_ms / 1000.0 if self.p95_latency_ms else
self.ewma_p95_seconds</p>
<p>if self.ewma_p95_seconds is None:</p>
<p># No real samples at all yet — bootstrap only (unchanged
fallback).</p>
<p>return self.bootstrap_p95_latency_seconds</p>
<p>if self.bootstrap_p95_latency_seconds is None:</p>
<p># No bootstrap available (calibration couldn't reach Drive this
run)</p>
<p># — the live EWMA is all we have, use it directly.</p>
<p>return self.ewma_p95_seconds</p>
<p>seed_weight = (1.0 - self.ewma_alpha) ** self.samples_seen</p>
<p>blended = seed_weight * self.bootstrap_p95_latency_seconds \</p>
<p>+ (1.0 - seed_weight) * self.ewma_p95_seconds</p>
<p>log.debug(f"[Gate:{self.name}] blended p95:
seed_weight={seed_weight:.4f} "</p>
<p>f"bootstrap={self.bootstrap_p95_latency_seconds:.3f}s "</p>
<p>f"ewma={self.ewma_p95_seconds:.3f}s -&gt;
blended={blended:.3f}s")</p>
<p>return blended</p></td>
</tr>
</tbody>
</table>

6A.3 — Why this is provably correct, not just plausible

- Continuity: seed_weight(n) = (1-α)^n is a smooth, strictly decreasing
  function of n for α∈(0,1) — there is no threshold, no step, no
  discontinuity at n=20 or any other count. At n=0, seed_weight=1 (100%
  bootstrap, matching the pre-fix behavior exactly at the cold start).
  As n→∞, seed_weight→0 monotonically.

- Guaranteed convergence: for any α∈(0,1), (1-α)^n → 0 as n→∞ regardless
  of how slowly samples arrive — the estimator can never get permanently
  stuck on the bootstrap value the way the quota-gated version did,
  because there is no minimum sample count required for progress to
  occur; every single sample moves seed_weight measurably.

- Bounded lag, closed form: with the default α=0.15, seed_weight after n
  samples is 0.85^n — 50% decayed by n≈4, 90% decayed by n≈14, 99%
  decayed by n≈28. This mirrors Jacobson-Karels' own choice of
  α=1/8=0.125 for TCP SRTT, chosen for the same reason: fast enough to
  track real conditions, slow enough that one noisy sample can't swing
  the estimate.

- No regression on the full-window case: once window fills (20/20),
  current_p95_latency_seconds() falls back to the exact rolling
  percentile exactly as 5B-ii already specified — 6A only changes
  behavior in the previously-undefined 1..19-sample gap, which used to
  silently mean 'use the stale bootstrap,' full stop.

- Failure mode eliminated: the specific real-hardware failure (4 samples
  in 19 minutes, p95 frozen at exactly the bootstrap value for 226
  consecutive ticks) is structurally impossible after this fix — by
  sample 4, seed_weight is already down to 0.85^4≈0.52, so the estimate
  is already materially different from the raw bootstrap value, and it
  keeps moving with every subsequent sample no matter how sparse they
  are.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — ewma_alpha is a tuning knob, not a per-device
calibration value</strong></p>
<p>Unlike floor/safety_ceiling (device-calibrated, guide 2.4),
ewma_alpha is a fixed constant shared across all devices — it controls
how fast the estimator trusts new evidence, not what the evidence itself
says. Do not derive it from calibration; a hand-picked, documented
constant is correct here (same status as TCP's α=1/8), and 0.15 is the
default — see EWMA_ALPHA_P95 in config.py, 6B.</p></td>
</tr>
</tbody>
</table>

6A.4 — Tests required before this ships

| **\#** | **Test**                                  | **Passes if**                                                                                                                                                                                                                                                                |
|--------|-------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 1      | Zero-sample cold start                    | current_p95_latency_seconds() returns exactly bootstrap_p95_latency_seconds when samples_seen=0                                                                                                                                                                              |
| 2      | Convergence monotonicity                  | For a constant-latency sample stream, seed_weight strictly decreases every call and blended value moves monotonically toward the sample value (never oscillates away from it)                                                                                                |
| 3      | Sparse-sample regression (the actual bug) | With exactly 4 samples spread over simulated real time (mirroring the 19-minute reference-hardware run) and a bootstrap seed known to be stale, blended p95 differs from the raw bootstrap value by \>40% — i.e. this exact scenario can no longer produce a frozen estimate |
| 4      | Full-window fallback unchanged            | At window maxlen samples, current_p95_latency_seconds() output matches the pre-6A rolling-percentile value to within floating-point tolerance — no regression to 5B-ii's existing behavior                                                                                   |
| 5      | No bootstrap available                    | samples_seen\>0, bootstrap_p95_latency_seconds=None -\> returns ewma_p95_seconds directly, never crashes on the None                                                                                                                                                         |

**Deliverable: gate.py's current_p95_latency_seconds() blends live and
seed data continuously via geometric decay instead of gating on a
20-sample quota; record_sample() updates the EWMA unconditionally on
every call; evaluate()'s own AIMD window logic is untouched. 5/5 new
unit tests pass in tests/test_gate_section6a.py.**

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 6B — Direction-Agnostic Instrumentation &amp;
Active Probe</strong></p>
<p>Work on this section alone. Files to have open:
sync_engine/sync_ops.py, sync_engine/apply_ops.py,
sync_engine/throttle_monitor.py, sync_engine/config.py.</p>
<p>Goal: close the architecture-level gap behind JUDGMENT CALL 2 — a
device whose real traffic is lopsided in one direction must still keep
the bandwidth Gate fed with real network-transit samples, and must never
go more than a bounded interval without one.</p></td>
</tr>
</tbody>
</table>

6B.1 — What is actually broken

throttle_monitor.py:61-67's JUDGMENT CALL 2 routes every upload chunk's
full latency (network transit + any local read) into the bandwidth Gate,
and every download chunk's full latency (network transit + local disk
write) into the disk_io Gate — an all-or-nothing split by transfer
direction, not by which physical resource the time was actually spent
on. On a receiver-heavy device, real network-transit time is being
measured constantly (every download chunk crosses the network too) but
is being filed entirely under disk_io, where it is indistinguishable
from disk contention. The bandwidth Gate — meant to represent 'the
network,' calibrated bidirectionally per guide 2.4's baseline
(upload+download blob) — receives real data only from the rare/absent
opposite-direction traffic.

6B.2 — Root-cause fix, part 1: split each chunk's own timing by
resource, not by direction

Both sync_ops.py (upload) and apply_ops.py (download) already time the
network transfer and the local I/O as separate internal steps — they
just weren't reporting them separately. Change each call site to report
two samples per chunk instead of one:

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># sync_ops.py — upload path (was: single
report_chunk_result("bandwidth", ...))</p>
<p>t_net_start = time.monotonic()</p>
<p># ... perform the network upload of this chunk ...</p>
<p>net_latency_ms = (time.monotonic() - t_net_start) * 1000.0</p>
<p>report_chunk_result("bandwidth", upload_ok, net_latency_ms) # network
leg -&gt; bandwidth, both directions</p>
<p>t_local_start = time.monotonic()</p>
<p># ... any local read/hash work for this chunk, if applicable ...</p>
<p>local_latency_ms = (time.monotonic() - t_local_start) * 1000.0</p>
<p>if local_latency_ms &gt; 0:</p>
<p>report_chunk_result("disk_io", upload_ok, local_latency_ms) # local
leg -&gt; disk_io, both directions</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># apply_ops.py — download path (was: single
report_chunk_result("disk_io", ...))</p>
<p>t_net_start = time.monotonic()</p>
<p># ... perform the network download of this chunk ...</p>
<p>net_latency_ms = (time.monotonic() - t_net_start) * 1000.0</p>
<p>report_chunk_result("bandwidth", download_ok, net_latency_ms) #
network leg -&gt; bandwidth, both directions</p>
<p>t_write_start = time.monotonic()</p>
<p>with open(local_path, "r+b") as f:</p>
<p>f.write(chunk_bytes)</p>
<p>write_latency_ms = (time.monotonic() - t_write_start) * 1000.0</p>
<p>report_chunk_result("disk_io", download_ok, write_latency_ms) # local
write -&gt; disk_io, both directions</p></td>
</tr>
</tbody>
</table>

Net effect: the bandwidth Gate now receives real samples from every
chunk transferred in either direction, and the disk_io Gate likewise.
The Gate that represents a physical resource is fed by every event that
actually touches that resource — the direction of the transfer is no
longer a determinant of which Gate learns anything.

6B.3 — Root-cause fix, part 2: a scheduled keepalive probe,
belt-and-suspenders

6B.2 alone would have fixed the reference-hardware failure (this device
did have real downloads the whole time, so 'bandwidth' would now get
real samples from every one of them). But a device that is genuinely
idle in one direction for an extended stretch — the scenario the guide's
original design never accounted for — still deserves a bound on how
stale any Gate's data can get. Add a small, scheduled synthetic probe,
reusing the exact blob-transfer mechanism calibration.py already uses
for the startup baseline (guide 2.4):

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># config.py — new constants</p>
<p>BANDWIDTH_PROBE_BLOB_KB = 64 # small: a keepalive, not a
re-calibration</p>
<p>BANDWIDTH_PROBE_INTERVAL_SECONDS = 60 # bound on how stale
bandwidth's live data can get</p>
<p>EWMA_ALPHA_P95 = 0.15 # 6A's smoothing factor, single source of
truth</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># throttle_monitor.py — inside _run_tick(), before the
admission/bandwidth/disk_io loop</p>
<p>bandwidth_gate = LOCAL_GATES.get("bandwidth")</p>
<p>if bandwidth_gate is not None:</p>
<p>seconds_since_last_sample = time.monotonic() -
bandwidth_gate.last_sample_monotonic \</p>
<p>if bandwidth_gate.last_sample_monotonic else float("inf")</p>
<p>if seconds_since_last_sample &gt;=
BANDWIDTH_PROBE_INTERVAL_SECONDS:</p>
<p>log.info(f"[ThrottleMonitor] bandwidth Gate stale for "</p>
<p>f"{seconds_since_last_sample:.0f}s — firing keepalive probe "</p>
<p>f"({BANDWIDTH_PROBE_BLOB_KB}KB)")</p>
<p>_fire_bandwidth_probe() # reuses calibration.py's blob-upload helper;
result</p>
<p># goes through the SAME report_chunk_result("bandwidth", ...)</p>
<p># path as real traffic — no separate code path to drift</p></td>
</tr>
</tbody>
</table>

The probe is intentionally tiny (64KB vs. calibration's original blob)
and capped to fire only when the Gate has genuinely gone quiet — it is a
floor on staleness, not a recurring tax on bandwidth. gate.py needs one
small addition to support the staleness check: record
last_sample_monotonic = time.monotonic() inside record_sample()
(alongside the 6A additions).

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — do not let the probe itself compete with the
pool it's measuring</strong></p>
<p>Fire the probe outside TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE
acquisition — it must not consume a permit from either pool, or a
starved bandwidth Gate would make its own remedy harder to schedule.
This mirrors the existing rule that calibration itself must not run
under fleet load (guide 2.4's caution box).</p></td>
</tr>
</tbody>
</table>

6B.4 — Tests required before this ships

| **\#** | **Test**                                  | **Passes if**                                                                                                                                                                                  |
|--------|-------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 1      | Download-only workload feeds bandwidth    | A simulated download-only run (mirroring the reference-hardware test) shows bandwidth Gate's samples_seen \> 0 within the first few chunks, not stuck at the pre-fix count of ~4 in 19 minutes |
| 2      | Upload-only workload feeds disk_io        | Symmetric case — an upload-only run still produces real disk_io samples from the local read/hash leg                                                                                           |
| 3      | Probe fires only when stale               | Gate with recent real samples never triggers \_fire_bandwidth_probe(); a genuinely idle Gate fires it within one tick of crossing BANDWIDTH_PROBE_INTERVAL_SECONDS                             |
| 4      | Probe doesn't touch TRANSFER_SEMAPHORE    | Probe execution recorded with zero change to either semaphore's acquire/release counters                                                                                                       |
| 5      | Reference-hardware regression, end to end | Re-running the exact mixed small-burst + large-payload scenario that produced gate4=1 for 226 ticks now shows gate4 climbing past 1 within the AIMD window's normal increase cadence           |

**Deliverable: every chunk transfer, regardless of direction, reports
both a network-leg sample (bandwidth) and a local-I/O-leg sample
(disk_io); a bounded, semaphore-exempt keepalive probe caps how stale
the bandwidth Gate's live data can ever get. 5/5 new tests pass in
tests/test_throttle_monitor_section6b.py.**

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>SECTION 6C — Bounded Retry / Circuit Breaker for Download
Workers</strong></p>
<p>Work on this section alone. Files to have open:
sync_engine/apply_ops.py, sync_engine/config.py.</p>
<p>Goal: a chunk whose local write target has permanently disappeared
must fail fast and once, never retry indefinitely. Independent of 6A/6B
— no shared code, can ship in any order relative to them.</p></td>
</tr>
</tbody>
</table>

6C.1 — What is actually broken

apply_ops.py's download_worker (around the open(local_path, "r+b") call)
has no bound on retry attempts and no check for whether the local
target's parent directory still exists before each attempt. On the
reference-hardware run, deleting the destination folder mid-transfer put
one chunk (burst_000070.bin) into a retry loop that ran for 7+ minutes
straight — every 1-2 seconds, indefinitely, with no backoff and no exit
condition — consuming a worker slot and repeatedly reporting ok=False
into the disk_io Gate's window the entire time it ran, which
independently degraded that Gate's own measurements during the
concurrent large-payload test.

6C.2 — Root-cause fix: bounded exponential backoff with an explicit
give-up state

This is the standard circuit-breaker pattern (Hystrix / resilience4j /
AWS SDK retry policies) — a bounded, provably-terminating retry schedule
instead of an open-ended loop:

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># config.py — new constants</p>
<p>MAX_CHUNK_RETRY_ATTEMPTS = 5</p>
<p>CHUNK_RETRY_BASE_DELAY_SECONDS = 0.5</p>
<p>CHUNK_RETRY_MAX_DELAY_SECONDS = 8.0</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p># apply_ops.py — download_worker, chunk write path</p>
<p>def _write_chunk_with_backoff(local_path, chunk_bytes, chunk_index,
file_uuid):</p>
<p>parent_dir = os.path.dirname(local_path)</p>
<p>for attempt in range(1, MAX_CHUNK_RETRY_ATTEMPTS + 1):</p>
<p>if not os.path.isdir(parent_dir):</p>
<p># The destination was removed out from under us — this is not a</p>
<p># transient error, it will never succeed. Fail fast, once.</p>
<p>log.error(f"[Download:Abandoned] Chunk {chunk_index} for "</p>
<p>f"{os.path.basename(local_path)}: parent directory "</p>
<p>f"gone — target permanently unwritable, giving up "</p>
<p>f"after {attempt-1} attempt(s)")</p>
<p>report_chunk_result("disk_io", False, 0.0) # exactly ONE failure</p>
<p># reported, not one per retry</p>
<p>return False</p>
<p>try:</p>
<p>t0 = time.monotonic()</p>
<p>with open(local_path, "r+b") as f:</p>
<p>f.seek(chunk_index * CHUNK_SIZE)</p>
<p>f.write(chunk_bytes)</p>
<p>report_chunk_result("disk_io", True, (time.monotonic() - t0) *
1000.0)</p>
<p>return True</p>
<p>except FileNotFoundError:</p>
<p>if attempt == MAX_CHUNK_RETRY_ATTEMPTS:</p>
<p>log.error(f"[Download:Abandoned] Chunk {chunk_index} for "</p>
<p>f"{os.path.basename(local_path)}: gave up after "</p>
<p>f"{MAX_CHUNK_RETRY_ATTEMPTS} attempts — target "</p>
<p>f"file never appeared")</p>
<p>report_chunk_result("disk_io", False, 0.0)</p>
<p>return False</p>
<p>delay = min(CHUNK_RETRY_MAX_DELAY_SECONDS,</p>
<p>CHUNK_RETRY_BASE_DELAY_SECONDS * (2 ** (attempt - 1)))</p>
<p>log.warning(f"[Download:Retry] Chunk {chunk_index} for "</p>
<p>f"{os.path.basename(local_path)}: attempt "</p>
<p>f"{attempt}/{MAX_CHUNK_RETRY_ATTEMPTS} failed, "</p>
<p>f"retrying in {delay:.1f}s")</p>
<p>time.sleep(delay)</p>
<p>return False # unreachable, defensive</p></td>
</tr>
</tbody>
</table>

6C.3 — Why this terminates, provably

- Bounded attempt count: the for-loop over range(1,
  MAX_CHUNK_RETRY_ATTEMPTS+1) has a fixed, finite upper bound — the
  function cannot retry forever by construction, unlike the pre-fix
  version which had no loop bound at all.

- Fast-path exit on a non-transient condition: checking
  os.path.isdir(parent_dir) before each attempt turns 'the destination
  is permanently gone' from an error that gets rediscovered every retry
  into a one-time check that exits immediately — this is what actually
  collapses a potential 7-minute loop down to a single log line.

- Bounded backoff, standard doubling-with-cap: delay = min(cap, base \*
  2^(attempt-1)) is the textbook exponential-backoff schedule (same
  shape as TCP retransmission timers and AWS SDK defaults) — total
  worst-case time spent retrying a single chunk before giving up is
  bounded and small (with the defaults above: 0.5+1+2+4+8 = 15.5s worst
  case, not 7+ minutes).

- Single failure report, not one per retry: report_chunk_result is
  called exactly once per chunk's final outcome, not once per attempt —
  this prevents the retry storm from itself polluting the disk_io Gate's
  rolling window with dozens of duplicate failure samples, which was an
  independent side-effect of the original bug (it degraded disk_io's own
  p95 reading during the concurrent large-payload test).

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>CAUTION — this does not change what counts as a permanent
local-file error, only how it's handled</strong></p>
<p>A transient FileNotFoundError (e.g. a brief race with folder
creation) still gets its full MAX_CHUNK_RETRY_ATTEMPTS budget — the
isdir() fast-path only short-circuits when the parent directory itself
is confirmed gone, not on the first raw FileNotFoundError. Do not
collapse these two cases into one check; a legitimately transient race
deserves its retries.</p></td>
</tr>
</tbody>
</table>

6C.4 — Tests required before this ships

| **\#** | **Test**                              | **Passes if**                                                                                                                                                                                        |
|--------|---------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 1      | Bounded retry count                   | A chunk whose target never appears makes exactly MAX_CHUNK_RETRY_ATTEMPTS attempts, then stops — never a 6th call                                                                                    |
| 2      | Fast-path on missing parent directory | Deleting the parent directory before the first attempt results in exactly 1 attempt and an immediate abandon, not a full retry budget                                                                |
| 3      | Exponential backoff shape             | Recorded delays between attempts match base\*2^(n-1) capped at CHUNK_RETRY_MAX_DELAY_SECONDS, in order                                                                                               |
| 4      | Single failure report per chunk       | report_chunk_result("disk_io", False, ...) is called exactly once for an abandoned chunk, regardless of attempt count                                                                                |
| 5      | Transient race still recovers         | A target that appears on attempt 2 of 5 succeeds normally and reports exactly one True result                                                                                                        |
| 6      | Reference-hardware regression         | Re-running the exact delete-mid-transfer scenario that produced 7+ minutes of retries on burst_000070.bin now shows the chunk abandoned within CHUNK_RETRY_MAX_DELAY_SECONDS-scale time, not minutes |

**Deliverable: download_worker retries a missing local target a bounded
number of times with exponential backoff, fast-exits when the parent
directory is confirmed gone, and reports exactly one failure per
abandoned chunk. 6/6 new tests pass in
tests/test_apply_ops_section6c.py.**

3\. Real-hardware re-verification (non-negotiable, same standard as
5B-ii §3)

This guide is not complete on in-process test suites alone — same rule
as every prior sub-section in this series. After 6A+6B+6C all ship:

- Re-run the 5C-i Closure Checklist's test \#1 (small-file baseline)
  untouched — do not delete or modify the destination folder mid-run —
  and confirm gate4 climbs past 1 within the AIMD window's normal
  cadence, not stuck at tick 1's value.

- Confirm via grep on the fresh log that the bandwidth Gate's
  samples_seen count tracks with real chunk volume, not stuck in single
  digits over a multi-minute run.

- Re-run the mixed scenario (small burst + concurrent large payload) and
  confirm no chunk produces more than MAX_CHUNK_RETRY_ATTEMPTS log lines
  even if a destination is deliberately deleted mid-run — this is now an
  expected, bounded, recoverable event, not a test hazard to avoid.

- Only then re-run the original 5C-i Closure Checklist itself end-to-end
  for the 9,000-11,000 files/hour sign-off.

4\. Consolidated cautions from this guide (add to 5F)

- An estimator that requires a fixed sample quota before trusting any
  real data will get stuck exactly like early TCP RTT estimation did —
  blend continuously with geometric decay instead (6A).

- Never split per-chunk gate reporting by transfer direction when the
  thing being measured is a physical resource (network vs. disk) — route
  by which resource the time was spent on, on every transfer, in both
  directions (6B).

- A Gate with no bound on how stale its live data can get is not
  actually 'live' — pair every passive reporting path with an active,
  semaphore-exempt keepalive probe (6B).

- Any retry loop without a fixed attempt bound and an explicit give-up
  state is not a retry policy, it's an infinite loop with extra steps —
  use bounded exponential backoff with a fast-path for
  confirmed-permanent failures (6C).

- A retry storm must report its outcome once, not once per attempt —
  otherwise it silently pollutes the very Gate window it's supposed to
  be protecting (6C).

*End of guide. This document — not just code comments — is the source of
truth for why 6A/6B/6C are sequenced and formulated this way. Update
this document, not just CHANGES_v25.6.md, any time the EWMA alpha, probe
interval, or retry schedule is retuned.*
