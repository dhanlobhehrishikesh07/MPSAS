> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

MPSAS — Section 5B‑ii Developer Guide

Dynamic BDP-Based Lane Derivation (Regression Fix for Section 5B)

*Companion to MPSAS_Section5_RootCause_Developer_Guide.docx (Sections
5A–5F) and MPSAS_Section5C_Split_Developer_Guide.docx (5C‑i / 5C‑ii).
This guide exists because the real-hardware retest mandated by 5C‑i.3 /
5C‑ii.3 found a regression that traces back to Section 5B, not to 5C‑i's
pool split. This document is the permanent fix for that regression — a
structural one, not a retuned constant.*

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>A dependency note before you start — read this
first</strong></p>
<p>This sub-section touches gate.py, config.py, calibration.py,
throttle_monitor.py, and state.py. It replaces — not patches — 5B's
rate_to_lanes()/target_seconds_per_chunk() pair. Both
TRANSFER_SEMAPHORE's derivation and LARGE_PAYLOAD_SEMAPHORE's derivation
(5C‑i) call into the same replaced function, so this is a single fix
that closes the bug in both pools at once. Do not ship 5D (requeue /
throughput-floor enforcement) until this sub-section's own test pass
(Section 3 below) is green — 5D builds on a throughput floor number that
this sub-section changes the meaning of.</p></td>
</tr>
</tbody>
</table>

5B‑ii.1 — What is actually broken

rate_to_lanes() converts a measured rate (Mbps or MB/s) into a lane
count using two constants that were never derived from anything live:

- CHUNK_SIZE = 10 MB — the size of the unit of work being scheduled.

- target_seconds_per_chunk() = 70% of the gate's static
  latency_threshold_ms — a fixed time budget a chunk is "allowed" to
  take.

Lanes = (rate ÷ 8 or rate) × target_seconds ÷ CHUNK_SIZE. With
CHUNK_SIZE fixed at 10 MB and target_seconds fixed at ~3.5s, a device
needs

≥ ~22.9 Mbps of real bandwidth just to clear 1.0 lane. Below that — a
normal upload speed for most real connections — the formula floors
TRANSFER_SEMAPHORE at 1 permit, regardless of how large the admission
ceiling is (48 in the observed run). The exact same formula, reused
verbatim by 5C‑i for LARGE_PAYLOAD_SEMAPHORE (throttle_monitor.py,

Once floored at 1 permit, completions become too sparse to fill the AIMD
windows that would otherwise let the gate learn its way back up
(observed: admission's window stayed at 0/20 for the entire ~24‑minute
reference-hardware run) — a self-reinforcing cold start with no built-in
exit.

Root defect, stated generally: **any "how many lanes" decision that
depends on a hand-picked time budget instead of a live measurement will
floor to 1 the moment real throughput falls under whatever speed that
hand-picked budget silently assumed.**

5B‑ii.2 — Root-cause fix: derive lanes from live measurement, not a
guessed constant

5B‑ii.2.1 The formula — Bandwidth-Delay Product / Little's Law

This is not a new invention — it is the standard way networking and
queueing systems size an in-flight window, and every input it needs is
already measured live somewhere in this codebase.

> lanes_needed = observed_throughput_bytes_per_sec  
> × observed_completion_seconds  
> ÷ bytes_per_chunk

In plain terms: *how many chunks have to be in flight at once, given how
fast data actually moves right now and how long a chunk actually takes
to finish right now, to keep that throughput saturated.*

Every quantity on the right is already live in this codebase — nothing
new needs to be invented:

- observed_throughput_bytes_per_sec — the gate's own evaluate() rate
  reading (bandwidth Gate for the small pool, BASELINE_MBPS_LARGE's
  rolling value for the large pool, disk_io Gate for disk).

- observed_completion_seconds — the gate's own rolling p95 latency,
  already computed every tick and already printed in the debug log
  ("clean window (failures=0, p95=2110.0ms)"). This replaces
  target_seconds_per_chunk() entirely — there is no more hand-picked
  time budget.

- bytes_per_chunk — CHUNK_SIZE, unchanged. Real transfers keep moving in
  10 MB chunks; only the lane-count math stops assuming a 10 MB chunk
  must finish in a fixed 3.5s.

5B‑ii.2.2 One shared function, every call site

Replace gate.rate_to_lanes() with a single function, gate.bdp_lanes(),
that every current and future pool calls with its own live numbers. This
is the structural part of the fix: today's bug exists in two places
(TRANSFER_SEMAPHORE and LARGE_PAYLOAD_SEMAPHORE) only because the same
formula was hand-copied into both call sites in throttle_monitor.py. One
function, called from both places, means the next pool that gets added
(5D's requeue lanes, a future disk-tier pool, anything) inherits the fix
automatically instead of re-introducing the bug a third time.

> def bdp_lanes(throughput_bytes_per_sec: float,  
> p95_latency_seconds: float,  
> bytes_per_chunk: int) -\> float:  
> """Bandwidth-Delay Product lane count. Replaces rate_to_lanes()  
> + target_seconds_per_chunk(). Every input is a live measurement;  
> none is a hand-picked constant."""  
> if throughput_bytes_per_sec \<= 0 or p95_latency_seconds \<= 0 or
> bytes_per_chunk \<= 0:  
> return 0.0  
> return (throughput_bytes_per_sec \* p95_latency_seconds) /
> bytes_per_chunk

5B‑ii.2.3 Rolling window, not a single tick

Feed bdp_lanes() from the SAME rolling window each Gate already
maintains for its AIMD decision (guide 2.5's "no single-sample
decisions" rule already applies here — reuse it, don't build a second
window). As real throughput or latency shifts tick to tick, the lane
count shifts with it automatically. Nobody retunes a constant again —
the formula tracks reality by construction.

5B‑ii.2.4 Bootstrap — fixing the cold-start deadlock

A rolling window needs samples before it means anything, and a device
floored at 1 lane can't generate samples fast enough to fill one. Close
this the same way TCP slow-start does: seed the very first
p95_latency_seconds / throughput_bytes_per_sec reading from
calibration.py's own one-time startup measurement (already computed,
already logged — see "\[Calibration\] DONE ...") instead of leaving the
gate at 0/None. Once the rolling window accumulates enough real samples
(the existing window-size threshold, unchanged), control hands over from
the calibration seed to the live rolling window automatically.

5B‑ii.2.5 Existing safety rails — unchanged

- Never resize a semaphore to 0 permits — the existing "floor at 1 for
  forward progress" rule stays exactly as is.

- Gate 0's admission ceiling remains the hard upper bound; 5C‑i's
  proportional cap (small_share_ceiling / large_share_ceiling) is
  untouched by this fix and continues to sit downstream of it.

- Fleet-lease ("Gate 4 always min(local, fleet_lease)") is untouched —
  this fix only changes how the local half of that min() is derived.

5B‑ii.3 — Tie-back to the non-negotiable success criteria

This sub-section is not complete on "no crash" or "numbers look
plausible." It is complete only when re-verified, on real reference
hardware, against both of the following — full accuracy and full success
rate, not just a throughput number:

| **\#** | **Test**                    | **Old pass condition**                                                   | **New pass condition (this guide)**                                                                                                                                                                      |
|--------|-----------------------------|--------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 1      | Small-file burst (baseline) | ≥ 9,000 files/hour, trending toward/above 11,000                         | ≥ 9,000–11,000 files/hour SUSTAINED, with 100% chunk/file success rate (0 failed or retried transfers) and 100% data accuracy (post-transfer checksum match on every file) over the full test window     |
| 2      | Huge single-payload         | Sustains measured baseline MB/s, no regression                           | Sustains the fresh per-device BASELINE_MBPS_LARGE (5C‑ii) for the full transfer, with 100% success rate and a verified checksum match — zero partial/failed large transfers                              |
| 3      | Mixed workload              | Gate 0/3 don't starve the huge transfer; Gate 1/2 don't starve the burst | Unchanged pass condition, but both \#1's and \#2's 100%-accuracy/100%-success requirements now apply simultaneously — a mixed run that hits throughput but drops even one file or one checksum is a fail |

Concretely: do not mark this sub-section done from a single run. Re-run
test \#1 and test \#2 back-to-back at least twice on the reference
machine, log every run's throughput, success rate, and checksum results
per the 4B.2 logging standard, and confirm all three numbers
(throughput, success rate, accuracy) independently before moving on. A
throughput pass with even one silent checksum mismatch or one
retried-but-not-logged chunk is not a pass.

Files this sub-section needs

*Upload only these to keep the chat small — same discipline as every
other sub-section in this series.*

| **File**                                 | **Role in this fix**                                                                                                                                                                                                                                                          |
|------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| sync_engine/gate.py                      | Primary edit — remove rate_to_lanes(); add bdp_lanes(); expose each Gate's rolling p95 latency as a readable attribute if not already.                                                                                                                                        |
| sync_engine/config.py                    | Remove target_seconds_per_chunk() and TARGET_CHUNK_LATENCY_MARGIN (no longer used by any call site after this fix). CHUNK_SIZE stays — real transfers still chunk at 10 MB.                                                                                                   |
| sync_engine/calibration.py               | Add the one-time bootstrap seed: after startup calibration, write the initial p95_latency_seconds/throughput_bytes_per_sec pair bdp_lanes() should use before the rolling window has enough samples.                                                                          |
| sync_engine/throttle_monitor.py          | Update both call sites — \_run_tick()'s small-pool derivation and \_derive_large_payload_pool_target()'s large-pool derivation — to call gate.bdp_lanes() with each pool's own live inputs, replacing the old rate_to_lanes()/target_seconds_per_chunk() pair in both places. |
| sync_engine/state.py                     | Read-only reference — resize_transfer_semaphore()/resize_large_payload_semaphore() themselves are unchanged; only the value fed into them changes.                                                                                                                            |
| tests/test_throttle_monitor_section4b.py | Extend the existing 8-test protocol with the 100%-success-rate / 100%-accuracy assertions from Section 3 above for tests \#1 and \#2.                                                                                                                                         |
| CHANGES_v25.5B.md / CHANGES_v25.5C-i.md  | Read-only reference — for the exact original names/line numbers of rate_to_lanes()/target_seconds_per_chunk() being removed.                                                                                                                                                  |

Cautions specific to this fix (add to the consolidated caution reference
in 5F)

- Never hand-pick a time budget for how long a unit of work "should"
  take — derive lane counts from a Gate's own live, rolling p95 latency,
  the same way admission/bandwidth/disk_io already derive their own
  thresholds from live windows. (5B‑ii)

- One lane-derivation function, every pool. A second, hand-copied
  implementation of the same formula is how this bug reached both
  TRANSFER_SEMAPHORE and LARGE_PAYLOAD_SEMAPHORE in the first place —
  any new pool must call bdp_lanes(), never re-derive its own version.
  (5B‑ii)

- A rolling window cannot bootstrap itself from zero traffic — every new
  lane-derivation window needs an explicit calibration-seeded starting
  value, or it will cold-start-deadlock exactly like this bug did.
  (5B‑ii)

- Throughput passing is not sufficient evidence of correctness on its
  own — every re-verification of test \#1/#2 must also confirm 100%
  success rate and a checksum-accuracy match, per Section 3 above, not
  throughput alone. (5B‑ii)

- Do not retune CHUNK_SIZE or add a new hand-picked constant as a
  workaround if a future device still floors at 1 lane after this fix
  ships — that would silently reintroduce the exact bug this guide
  removes. Investigate why the live p95/throughput readings are
  producing a low lanes_needed value instead. (5B‑ii)

Deliverable

gate.rate_to_lanes() and config.target_seconds_per_chunk() are removed
and replaced by a single gate.bdp_lanes(), derived from each Gate's own
live rolling throughput and p95 latency rather than a hand-picked chunk
size / time budget. Both TRANSFER_SEMAPHORE (small-file pool) and
LARGE_PAYLOAD_SEMAPHORE (5C‑i's large-payload pool) call the same
function with their own live inputs. A calibration-seeded bootstrap
value closes the cold-start deadlock observed on reference hardware.
Test \#1 and test \#2 are re-verified on real reference hardware with
100% success rate and 100% checksum accuracy in addition to the existing
throughput thresholds before 5C is considered closed and 5D begins.
