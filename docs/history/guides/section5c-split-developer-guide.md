> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

MPSAS — Section 5C Split Developer Guide

5C‑i (Dedicated Pool & Proportional Capping) and 5C‑ii (Real Baseline &
Rolling Corroboration)

Companion to MPSAS_Section5_RootCause_Developer_Guide.docx (Sections
5A–5F). This document exists for one reason: Section 5C as originally
scoped bundles two independent root-cause fixes into one deliverable,
which made it too large to complete inside a single free-tier chat
session the way 5A and 5B were. It splits 5C into the same "small file
list, one clear goal" shape the rest of Section 5 already uses — nothing
about the underlying fix changes, only how it's sequenced across two
conversations.

**A dependency note before you start — read this first**

The original Section 5C text writes the dedicated-pool fix (its 5C.2)
before the real-baseline fix (its 5C.3), but the pool-sizing logic
actually consumes the baseline's output number (BASELINE_MBPS_LARGE). If
you build the pool first, you're wiring a semaphore against a number
that doesn't exist yet. So even though this guide keeps the labels 5C‑i
and 5C‑ii, the correct work order is: build 5C‑ii first (it has no
dependency on anything below), then 5C‑i second (it needs 5C‑ii's
output). This mirrors the same dependency pattern the guide already uses
for 5A → 5B — the earlier sub-section produces a number the later one
consumes.

Section 5C‑ii — Real Per-Device Large-Payload Baseline & Rolling
Corroboration

Build this one first. It touches calibration.py only (plus one new
config constant) and has no dependency on 5C‑i — this is what makes it
safe to run start-to-finish in its own free-tier chat.

5C‑ii.1 What is actually broken

BASELINE_MBPS_LARGE = None means the large-payload branch of
check_throughput_floor() returns "not triggered" unconditionally — the
safety net is coded and wired, but structurally incapable of ever
firing, because there is nothing to compare a live reading against. The
naive fix — hardcode the one number the GODS run happened to observe
(2.45–4.59 MB/s) — is worse than no fix: it's specific to the network
and hardware that one run happened on, so it will false-positive on a
slower connection and false-negative on a faster one the moment
conditions differ. The gap is the absence of a per-device measurement,
not the absence of a constant.

5C‑ii.2 Root-cause fix — measure fresh at every calibration, corroborate
with a rolling window

- Extend calibration.py's existing large-payload path to run
  representative large-transfer trials at calibration time, the same
  confidence-based trial-count pattern 5A already introduced for
  bandwidth and disk — reuse that pattern rather than inventing a second
  calibration convention.

- Derive BASELINE_MBPS_LARGE from those fresh trials, per device, every
  time calibration runs — never carried over from a previous boot, and
  never shared across devices.

- As a second, independent corroboration (belt-and-suspenders, not a
  replacement), maintain a rolling learned baseline computed from real
  successful large-transfer throughput over the trailing 30–60 minutes.

- At any point check_throughput_floor needs a comparison value, use
  whichever of the two — fresh calibration or rolling baseline — is more
  conservative at that moment.

- Explicit non-goal for this sub-section: do not wire
  BASELINE_MBPS_LARGE into any semaphore or lane-count sizing yet. That
  consumption happens in 5C‑i. This sub-section's job stops at "the
  number is real and the existing safety-net branch can trigger," not at
  pool sizing.

5C‑ii.3 Tie-back to the non-negotiable success criteria

This sub-section does not touch TRANSFER_SEMAPHORE or any concurrency
limit, so it cannot, by itself, change the 9,000–11,000 files/hour
small-file baseline or peak throughput. The only behavior change is that
a previously-inert safety check can now fire on a genuine large-payload
degradation. Confirm in testing that nothing about small-file throughput
moved before treating this sub-section as complete.

**Files this sub-section needs (upload only these to keep the chat
small):**

- sync_engine/calibration.py — primary edit

- sync_engine/config.py — new BASELINE_MBPS_LARGE-related constants and
  the rolling-window size

- sync_engine/throttle_monitor.py — read-only reference, to confirm
  check_throughput_floor's call site; no sizing logic changes here

- Section 5A's CHANGES_v25.5A.md — for the existing
  derive_floor()/trial-count convention this reuses

***End of section. Deliverable:** BASELINE_MBPS_LARGE resolves to a
real, per-device number computed from fresh calibration trials (using
5A's confidence-based trial pattern), with a rolling 30–60 minute
learned baseline as independent corroboration, and
check_throughput_floor's large-payload branch is live rather than
permanently "not triggered." Semaphore/pool sizing is explicitly out of
scope here — that is 5C‑i.*

Section 5C‑i — Large-Payload Dedicated Pool & Proportional Capping

Build this one second, in a new chat, after 5C‑ii has shipped — it
consumes BASELINE_MBPS_LARGE as an already-real input rather than a None
placeholder.

5C‑i.1 What is actually broken

Small-file bursts and huge single-payload transfers currently share one
concurrency pool (TRANSFER_SEMAPHORE), sized from one Gate 4 number. The
original design guide's own analogy — a weigh station treating trucks
and motorcycles under different sub-policies on the same road —
describes exactly the split that never actually got built into code. One
Gate 4 number is being asked to be simultaneously correct for two
workloads with very different chunk-to-file ratios and latency
tolerances; test \#3 (mixed workload) exists precisely because this
tension was anticipated.

5C‑i.2 Root-cause fix — a dedicated pool, routed by the classifier that
already exists

- Reuse the existing classifier in throttle_monitor.py
  (avg_chunks_per_file \>= HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD) as the
  router deciding which semaphore a file's transfer acquires — not just
  which baseline applies to it. This makes the split structural rather
  than a shared number two workloads compete over.

- TRANSFER_SEMAPHORE keeps its existing sizing:
  admission/bandwidth/disk_io/fleet-lease, in lane counts per 5B. No
  change to how the small-file pool is derived.

- LARGE_PAYLOAD_SEMAPHORE is a new pool, sized from the same gate chain
  but evaluated against BASELINE_MBPS_LARGE — now a real number, because
  5C‑ii already shipped it.

- Both pools are then proportionally capped so neither can push total
  concurrency above Gate 0's admission ceiling. Reserve the
  large-payload share as a proportion of that ceiling, never as a fixed
  lane count or an uncapped second pool — a fixed number would either
  starve the large-payload pool on a small device or let both pools
  together exceed what the device can actually sustain.

5C‑i.3 Tie-back to the non-negotiable success criteria

Reserving pool capacity for large payloads must not reduce the
small-file pool's share below what sustains 9,000–11,000 files/hour.
Because the reservation is sized as a proportion of Gate 0's ceiling
rather than a fixed lane count, re-verify the small-file baseline test
(test \#1) on reference hardware immediately after this sub-section
ships, before treating 5C as closed and moving to 5D.

**Files this sub-section needs (upload only these to keep the chat
small):**

- sync_engine/throttle_monitor.py — primary edit: router + pool
  acquisition logic

- sync_engine/config.py — LARGE_PAYLOAD_SEMAPHORE sizing constants and
  the proportional-cap formula

- sync_engine/sync_ops.py — transfer path needs to acquire from the
  correct pool via the router

- sync_engine/gate.py — read-only reference for rate_to_lanes() from 5B,
  since LARGE_PAYLOAD_SEMAPHORE is sized the same way

- CHANGES from 5C‑ii — specifically the BASELINE_MBPS_LARGE constant
  name and where it now lives, so this sub-section's chat doesn't have
  to re-derive it

***End of section. Deliverable:** LARGE_PAYLOAD_SEMAPHORE exists and is
sized independently from TRANSFER_SEMAPHORE using the real
BASELINE_MBPS_LARGE from 5C‑ii; both pools are proportionally capped
against Gate 0's admission ceiling; the existing huge-payload classifier
now routes pool selection, not just baseline selection. Test \#1
(small-file baseline) re-verified as unaffected before moving to 5D.*

Cautions specific to this split (add to the consolidated caution
reference in 5F)

- Never hardcode BASELINE_MBPS_LARGE from a single past run's numbers —
  always derive it fresh, per device, at calibration, with a
  rolling-baseline corroboration. (5C‑ii)

- TRANSFER_SEMAPHORE + LARGE_PAYLOAD_SEMAPHORE must never together
  exceed Gate 0's admission ceiling — reserve the large-payload share
  proportionally, never as an uncapped second pool. (5C‑i)

- Still don't blend the files/hour and MB/s baselines into one number —
  the pool split must not quietly re-merge this. (5C‑i)

- Do not start 5C‑i's chat before 5C‑ii has shipped — the pool-sizing
  math needs a real BASELINE_MBPS_LARGE as input, not a None
  placeholder.

Keep this document as the source of truth for why 5C is sequenced this
way — the next developer picking up either half should be able to tell,
without re-reading the original guide, which sub-section they're in and
what it depends on.
