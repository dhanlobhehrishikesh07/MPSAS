> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

# MPSAS Multi-Gate Adaptive Throttling — Blueprint (Discussion Draft)

## 1. Your idea vs. the design — verdict

**Your framing:** "bouncer at the door checks CPU, inner layer checks bandwidth during the actual chunk payload, and allows/denies spawning of threads or chunks based on that."

That is **airport security, not a single gate** — and it's the right model. Two structurally different kinds of checks, in sequence, that don't do each other's job:

- **The bouncer (admission control)** — a cheap yes/no before any work starts at all. "Is there even room to begin?" Runs once per transfer attempt, looks at whole-device headroom (CPU, RAM), doesn't care about any single chunk.
- **The inner layer (flow control)** — a continuous, per-chunk check *while work is already running*. "Given what's happening right now — this chunk's speed, this chunk's retries — should the *next* chunk get a thread, or wait?" Runs every chunk/tick, looks at live throughput signals, not device-wide state.

This maps exactly onto your real code today:
- Bouncer = a new check at the top of `sync_ops.py` / wherever a transfer is first queued, before `init_transfer_entry()` in `transfer.py` runs.
- Inner layer = a live gate feeding the thread/chunk spawn point that currently reads the static `DYNAMIC_MAX_LANES` from `config.py`.

Nothing about this idea needs correcting — it just needs to be generalized from "CPU then bandwidth" (2 gates) to "every resource that can actually choke this pipeline" (the full list below), each with its own bouncer-then-inner-layer pair.

---

## 2. Real-life analogy — airport security, not a toll booth

Picture one international airport terminal, not one gate:

- **Curb check (Gate 0 — CPU/RAM headroom).** Before you're even let into the building: is the terminal itself over capacity? Coarsest, cheapest, fastest check. If no → you don't get in, nothing downstream matters.
- **Check-in counter (Gate 1 — bandwidth).** How many boarding passes can be issued per minute right now, given today's flight capacity? This decides *how many chunks per second* get released, not whether you're allowed in the building at all.
- **Baggage belt (Gate 2 — disk I/O).** Independent of check-in speed — a slow baggage system doesn't stop new people checking in, but it does cap how fast bags (chunks) actually get processed onto the plane (disk).
- **Customs/passport control (Gate 3 — Drive/Firebase API quota).** The one checkpoint where an *external authority* (not your airport) sets the hard rule — you don't get to negotiate with customs, you read their posted limits and obey them exactly. This is the one gate that should never be a soft AIMD guess; it's authoritative.
- **Gate agent boarding pace (Gate 4 — concurrency pool / ThreadPoolExecutor size).** The actual number of people walking down the jet bridge per minute — this is the *output* of every earlier checkpoint combined, not an independent decision. It's `min()` of everything upstream.
- **Air traffic control (the monitor loop).** Watches every checkpoint continuously, and if one checkpoint slows down, radios back to slow the ones feeding it — this is your AIMD tick.

Same six-checkpoint shape as before; the difference from a simple toll plaza is that customs (Gate 3) is *authoritative*, not adaptive — your own security theater can't out-negotiate Google's published rate limit, so that one gate reads real headers/error codes, not a guessed threshold.

---

## 3. Full attribute list — every stage of one file's life, upload and download

| Stage | Hardware | Software / OS | Network — your side | Network — their side / Wi-Fi |
|---|---|---|---|---|
| **Admission** (before any work starts) | CPU core count, current CPU load %, RAM free, RAM pressure/swap | OS thread limit, process priority, antivirus scan overhead | — | — |
| **Read/chunk** (local file → chunks) | Disk type (SSD/HDD), disk queue depth, read IOPS, disk thermal throttling | Filesystem cache state, file-lock contention, chunk-size vs file-size fit | — | — |
| **Upload send** | NIC speed, NIC buffer/queue | TCP window size, concurrent-connection limit, TLS handshake overhead, DNS resolution time | Uplink bandwidth, upload saturation from other apps, ISP throttling, packet loss, jitter | Wi-Fi RSSI, channel congestion, AP client count, 2.4 GHz vs 5 GHz band |
| **Network transit** | — | Retry/backoff policy, keep-alive settings | Route latency (RTT), hop count, VPN overhead if present | Router NAT table limits, router CPU |
| **Receiver-side API** (Drive/Firebase) | — | Rate-limit headers, quota remaining, 429/503 responses, auth-token refresh latency | — | — |
| **Write/apply** (remote → disk) | Destination disk write speed, free disk space | Write buffering, journal/WAL overhead, on-write antivirus scan | Download bandwidth, contention with other downloads | Wi-Fi on the receiving device |
| **Verify/ack** | — | Hash/checksum CPU cost, DB/journal commit latency | Ack round-trip time | — |
| **Whole-cycle background noise** | Battery/thermal throttling (laptops), other processes competing for CPU | OS power-saving mode, background updates, GC pauses (Python: GIL contention is a real gate) | Total device bandwidth shared across all apps | Wi-Fi roaming/handoff, adapter sleep/wake |

**Weight shifts by test type — this is why one static constant can't win both:**
- **Small-file burst test** → admission overhead per file dominates (thread spawn cost, per-chunk Firebase writes, API-quota gate). CPU and Gate 3 matter most; bandwidth barely does.
- **Huge single-payload test** → sustained bandwidth + disk write speed dominate (Gate 1, Gate 2). Admission overhead is a rounding error since there's only one file.

---

## 4. Where each gate actually lives in your real module layout

Your codebase is already a clean 5-layer stack (`MODULARIZATION.md`), which happens to map onto the gates almost one-to-one:

| Layer | Modules | Gate that belongs here |
|---|---|---|
| **L0 — Foundation** | `config.py`, `utils.py` | Static ceilings/floors, per-device calibration constants. `DYNAMIC_MAX_LANES` currently lives here as a dead constant — it becomes a *live read* of Gate 4's current value instead. |
| **L1 — State/Clients** | `state.py`, `firebase_client.py`, `drive_client.py` | Gate 3 (API quota) reads live off `firebase_client.py`/`drive_client.py` response headers and error codes — this is the one gate that should *not* be computed, only read. `state.py` is the natural home for each gate's live `current_limit` (same pattern as `LIVE_STATE`, `PROJECT_SYNC_STATE` — shared-by-reference, mutated in place, never rebound). |
| **L2 — Transfer/Inventory/Journal** | `transfer.py`, `inventory.py`, `journal.py` | Gate 1 (bandwidth) and Gate 2 (disk) sensors get sampled around the actual chunk read/write calls that already happen here. `transfer.py`'s existing `_increment_rev` atomic-transaction pattern is the direct template for the fleet-wide shared token bucket discussed earlier — you already have the exact Firebase transaction primitive needed. |
| **L3 — Sync/Apply Ops** | `sync_ops.py`, `apply_ops.py`, `replay.py` | The actual thread/chunk spawn points that currently size off `DYNAMIC_MAX_LANES` — this is where Gate 4 (the derived concurrency pool) gets *consumed*, not decided. |
| **L4 — Watcher/Streams/Janitor** | `watcher.py`, `infra_stream.py`, `stream_bridge.py`, `reconciliation.py`, `janitor.py` | The monitor/tick loop belongs here, sitting next to `threads.py`'s existing `_loop_janitor` — which, again, already does a one-gate version of this (backlog-based interval doubling). The new monitor loop generalizes that exact pattern to all 5 gates instead of just backlog. |

Nothing here requires breaking your layering rule ("locks/shared state live in `state.py`, everything else imports it by reference") — the gates are just new shared objects following the same rule your `_active_listeners` fix already established.

---

## 5. Gate-to-gate order (unchanged from earlier discussion, now tied to real modules)

1. **Gate 0 (CPU/RAM)** — cheapest, runs every tick, gates everything downstream. If it says no, nothing else is even evaluated.
2. **Gate 1 (bandwidth)** and **Gate 2 (disk)** — run in parallel, independent of each other, only gated by Gate 0.
3. **Gate 3 (API quota)** — checked per-request against Drive/Firebase's own response, not on the tick timer. Authoritative, not adaptive.
4. **Gate 4 (concurrency pool)** — the *derived* value: `min(gate0, gate1, gate2, gate3)`. This is the only number that actually sets `ThreadPoolExecutor`/semaphore size in L3. Never set independently.
5. **Monitor loop (L4)** — samples all gates on a fixed tick (or every K completed chunks), re-solves step 4, same shape as `_loop_janitor`'s existing backlog check.

---

## 6. What's still just a discussion, not a plan yet

This document is the *shape* of the system and where it lands in your real files — it is not implementation. Before writing any code, the next decision points are:

- Which gates get a **safety ceiling** derived from hard physical facts (RAM, disk space, Drive's documented rate limit) vs. which are pure AIMD-optimized with no artificial cap.
- What the **per-device calibration pass** actually measures at startup (a few seconds of real chunk transfers to establish that machine's own baseline, so AIMD steps are percentage-of-capacity, not absolute constants — this is what makes the same code behave correctly on a 4-core laptop and a 32-core server).
- Whether the **fleet-wide shared quota** (Gate 3, since Drive/Firebase quota is pooled across all MPSAS instances, not per-device) is worth building now or deferred — this only matters once you're running more than one server against the same Firebase project/Drive folder concurrently.

Tell me which of these three you want to go deeper on next, and whether you want the full developer-guide/implementation doc after that, or one more round of design discussion first.
