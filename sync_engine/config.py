"""
sync_engine.config
───────────────────
Layer L0 — Foundation. Pure constants: paths, Firebase/Drive settings,
chunk size, timeouts, concurrency sizing. No internal dependencies, no
functions, no locks. Everything here is read-only after import.
"""
from pathlib import Path
import psutil
import debug_logger as log

# NOTE: this file now lives one level deeper than the original core.py
# (sync_engine/config.py instead of core.py at the project root), so APP_DIR
# must go up TWO parents (config.py -> sync_engine/ -> project root) to keep
# pointing at the same directory as before the split. This is the one path
# calculation that actually depends on file layout, so it gets a comment.
APP_DIR    = Path(__file__).parent.parent.resolve()
SERVER_DIR = APP_DIR / "Server"

FIREBASE_KEY      = APP_DIR / "serviceAccountKey.json"
FIREBASE_URL      = "https://oneclickserver-new-default-rtdb.firebaseio.com/"

# ── Fleet-quota pool key (Section 4 wiring fix) ────────────────────────────
# fleet_client.py's own docstring (guide 3.1, "five waiters, one kitchen")
# is explicit: the fleet coordination layer exists to protect the ONE Drive
# quota / ONE Firebase project every device in the fleet shares — it is
# NOT scoped per-device and NOT scoped per-sync-project (a device can run
# many sync projects at once; see threads.py _start_project_threads()).
# The only thing that's actually guaranteed identical across every real
# device that should share one quota pool is the Firebase project they're
# all pointed at — i.e. this file's own FIREBASE_URL constant. Deriving the
# pool key from it means every device built against the same Firebase
# project automatically shares one fleet pool with zero extra config, and
# a build pointed at a different Firebase project naturally gets its own
# independent pool (correct — different deployments shouldn't share quota).
#
# Firebase Realtime Database keys may not contain '.', '#', '$', '[', ']',
# or '/', so this strips down to just the project subdomain.
def _derive_fleet_pool_key(firebase_url: str) -> str:
    host = firebase_url.split("//", 1)[-1].split("/", 1)[0]   # "<slug>-default-rtdb.firebaseio.com"
    slug = host.split(".", 1)[0].removesuffix("-default-rtdb")
    return slug or "default_fleet_pool"

FLEET_POOL_KEY    = _derive_fleet_pool_key(FIREBASE_URL)
CLIENT_SECRETS    = APP_DIR / "client_secrets.json"
TOKEN_FILE        = APP_DIR / "token.json"
DRIVE_FOLDER_ID   = "1cE2SuhMg0e-BmTy6F6eB-G3a-dt9E1Zr"  # Google Drive "creation bucket"

CHUNK_SIZE        = 10 * 1024 * 1024   # 10 MB
TRANSFER_TIMEOUT  = 15 * 60            # 15 minutes before marking FAILED

# ── Section 5B‑ii (v25.5B‑ii) — Dynamic BDP-Based Lane Derivation ──────────
# Companion: MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx.
# target_seconds_per_chunk() and TARGET_CHUNK_LATENCY_MARGIN (formerly
# here, Section 5B) are REMOVED, not retuned. Both were a hand-picked time
# budget standing in for a value that should have been measured live —
# root defect, stated generally in the 5B‑ii guide: "any 'how many lanes'
# decision that depends on a hand-picked time budget instead of a live
# measurement will floor to 1 the moment real throughput falls under
# whatever speed that hand-picked budget silently assumed." That is
# exactly what happened: with CHUNK_SIZE fixed at 10MB and target_seconds
# fixed at ~3.5s, a device needed >= ~22.9 Mbps just to clear 1.0 lane.
#
# Replacement: gate.bdp_lanes() (Bandwidth-Delay Product / Little's Law)
# derives the lane count from each gate's own LIVE rolling p95 latency
# (gate.Gate.current_p95_latency_seconds()) instead of a static fraction
# of latency_threshold_ms. See gate.py's 5B‑ii block for the full
# root-cause writeup and the formula itself. CHUNK_SIZE below is
# unchanged — real transfers still chunk at 10MB; only the lane-count
# math stopped assuming a fixed completion time for that chunk.

# ── Section 5C‑ii (v25.5C‑ii) — Real Baseline & Rolling Corroboration ──────
# Companion: MPSAS_Section5C_Split_Developer_Guide.docx, Section 5C‑ii. Two
# new constants only — this sub-section is explicitly scoped to "make
# BASELINE_MBPS_LARGE a real number"; it does not touch semaphore/pool
# sizing (that consumption is 5C‑i, which runs after this ships).
#
# LARGE_PAYLOAD_CALIBRATION_MB sizes the calibration probe used to measure
# the large-payload baseline (calibration.py's
# _sample_large_payload_baseline()). Expressed as a multiple of CHUNK_SIZE
# rather than a second hardcoded MB constant, for the same reason 5A.3
# derived the bandwidth probe from CHUNK_SIZE instead of a fixed 2MB blob:
# a probe that isn't shaped like the transfer it's meant to represent
# measures the wrong thing. A single CHUNK_SIZE blob is shaped like
# ordinary small-file traffic (that's what the existing bandwidth probe
# above already measures); a huge single payload is several chunks
# back-to-back, so this probe needs to be several chunks too — not a
# second single-chunk probe with a different label. 5 chunks deliberately
# sits above throttle_monitor.py's HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD
# (4.0) so the probe is unambiguously shaped like what that classifier
# would itself call a huge-payload transfer — informational cross-
# reference only, not a runtime dependency (config.py/calibration.py are
# L0/L1 and must not import throttle_monitor.py, an L4 module).
LARGE_PAYLOAD_CALIBRATION_CHUNKS = 5
LARGE_PAYLOAD_CALIBRATION_MB = LARGE_PAYLOAD_CALIBRATION_CHUNKS * (CHUNK_SIZE // (1024 * 1024))

# 5C‑ii.2 bullet 3 (verbatim): "maintain a rolling learned baseline
# computed from real successful large-transfer throughput over the
# trailing 30-60 minutes." No guide-specified number inside that range —
# 45 minutes is the range's midpoint. Unlike RAM_HEADROOM_RESERVE_PCT
# above (which has a stated reason to lean toward its conservative edge),
# nothing in the guide favors either edge of this range, so the midpoint
# is the more defensible default absent evidence either way. Named here
# rather than left as a magic number inside throttle_monitor.py so
# Section 4 testing can retune it in one place.
ROLLING_LARGE_BASELINE_WINDOW_SECONDS = 45 * 60

# ── Section 5C‑i (v25.5C‑i) — Large-Payload Dedicated Pool & Proportional Capping ──
# Companion: MPSAS_Section5C_Split_Developer_Guide.docx, Section 5C‑i. Two
# things live here, promoted from throttle_monitor.py (L4) down to this L0
# module, specifically so sync_ops.py (L3) — which needs the SAME
# classifier to route a transfer to the right semaphore, per 5C‑i.2 bullet
# 1 ("reuse the existing classifier ... as the router") — can reach them
# without an L3 module importing an L4 module (MODULARIZATION.md's
# strictly-upward-only layering rule; same reason report_chunk_result/
# record_file_completed live in state.py instead of throttle_monitor.py —
# see that module's docstring, JUDGMENT CALL 2).
#
# HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD used to be a throttle_monitor.py-only
# module constant (guide 4A.3), used there for exactly one purpose:
# _select_active_baseline() picking which fleet-wide throughput floor
# (files/hour vs MB/s) applies to the current tick's rolling-window
# average. 5C‑i.2 bullet 1 asks for that SAME classifier to also decide,
# per file, which of the two transfer semaphores (TRANSFER_SEMAPHORE vs
# LARGE_PAYLOAD_SEMAPHORE) a transfer's chunks acquire — "not just which
# baseline applies to it." Moving the constant (and adding the one-line
# is_huge_payload() wrapper below) here is the smallest change that lets
# both call sites share one classifier instead of throttle_monitor.py
# keeping its copy and sync_ops.py growing a second, driftable one.
#
# Value is UNCHANGED from its original guide-4A.3 introduction (4.0) —
# this is a relocation, not a retune. One chunk per file is the
# small-burst norm (CHUNK_SIZE=10MB comfortably covers most small files),
# so anything averaging noticeably more chunks/file across a window is
# workload-shaped like the huge-single-payload test case.
HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD = 4.0


def is_huge_payload(chunk_count: float) -> bool:
    """THE classifier (5C‑i.2 bullet 1: "reuse the existing classifier ...
    as the router"). One implementation, two call sites:
      - throttle_monitor._select_active_baseline() passes a TICK-LEVEL
        average (avg_chunks_per_file across a rolling window of recently
        completed files) to decide which fleet-wide throughput floor
        applies.
      - sync_ops._upload_file_chunks() passes a single file's own
        total_chunks (that file's "average" chunks-per-file with n=1) to
        decide which semaphore (TRANSFER_SEMAPHORE vs
        LARGE_PAYLOAD_SEMAPHORE) its transfer acquires.
    Both readings are the same *shape* of number (chunks-per-file, over
    some window of one file or many) compared against the same threshold
    — that is what makes sharing one function correct rather than a
    coincidental reuse of a similarly-named constant.
    """
    return chunk_count >= HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD


# LARGE_PAYLOAD_POOL_RESERVE_PCT — 5C‑i.2 bullet 4 (verbatim): "Reserve the
# large-payload share as a proportion of that ceiling, never as a fixed
# lane count or an uncapped second pool." No guide-specified number.
# Chosen conservatively small (a quarter of Gate 0's admission ceiling)
# for two reasons the guide itself supplies:
#   1. 5C‑i.3's non-negotiable constraint: reserving pool capacity for
#      large payloads "must not reduce the small-file pool's share below
#      what sustains 9,000-11,000 files/hour" — the small-file pool is the
#      one with a hard numeric success criterion attached to it, so it
#      gets the majority share by default.
#   2. Huge single-payload transfers are the LESS FREQUENT of the two
#      workload shapes in the design guide's own worked scenarios (test #3
#      "mixed workload" pairs a small-file burst against occasional large
#      transfers, not the reverse) — a quarter of the ceiling is enough to
#      stop a large transfer from being starved to zero lanes by a
#      small-file burst (the bug this sub-section fixes) without handing
#      it a share disproportionate to how often it actually runs.
# Retunable in one place; 5C‑i.3 asks that test #1 (small-file baseline)
# be re-verified on reference hardware immediately after any change here.
LARGE_PAYLOAD_POOL_RESERVE_PCT = 0.25


# ── Section 6B (v25.6B) — Direction-Agnostic Instrumentation & Active Probe ─
# Companion: MPSAS_Section6_Split_Developer_Guide.docx, Section 6B.
# Closes throttle_monitor.py's JUDGMENT CALL 2 directional blind spot: a
# device whose real traffic is lopsided in one direction (e.g. almost all
# downloads) must still keep the bandwidth Gate fed with real
# network-transit samples from every chunk, in both directions — and must
# never go more than a bounded interval without one.
#
# BANDWIDTH_PROBE_BLOB_KB — deliberately small: a keepalive, not a
# re-calibration. Reuses calibration.py's existing blob-transfer mechanism
# (guide 2.4) at 1/many-times the size of the startup baseline blob.
BANDWIDTH_PROBE_BLOB_KB = 64

# BANDWIDTH_PROBE_INTERVAL_SECONDS — the bound on how stale the bandwidth
# Gate's live data can ever get before the probe fires. 60s: comfortably
# shorter than the ~19-minute reference-hardware session that produced the
# frozen-estimate bug (6A/CHANGES_v25.6A.md), while not so short that the
# probe becomes a recurring tax on bandwidth for a device that's genuinely,
# briefly idle in one direction.
BANDWIDTH_PROBE_INTERVAL_SECONDS = 60

# EWMA_ALPHA_P95 — 6A's smoothing factor (sync_engine/gate.py), promoted
# here as its single source of truth now that 6B introduces the config.py
# convention of naming tunable-but-not-per-device constants explicitly.
# Unchanged from 6A's hardcoded default — this is a relocation, not a
# retune. See CHANGES_v25.6A.md's caution: this is a fixed constant shared
# across all devices (same status as TCP's alpha=1/8), never derived from
# per-device calibration.
EWMA_ALPHA_P95 = 0.15


# ── Section 6C — Bounded Retry / Circuit Breaker for Download Workers ──────
# Companion: MPSAS_Section6_Split_Developer_Guide.docx, 6C. Root cause:
# apply_ops.py's download_worker had no bound on retry attempts against a
# chunk whose local write target had permanently disappeared (parent dir
# deleted mid-transfer) — on the reference-hardware run this produced a
# 7+ minute unbounded retry loop against burst_000070.bin, every 1-2s,
# each failed attempt also polluting the disk_io Gate's rolling window
# with a duplicate failure sample. Standard circuit-breaker pattern
# (Hystrix / resilience4j / AWS SDK retry policies) below: a bounded,
# provably-terminating schedule with a fast-path exit for the
# confirmed-permanent case (parent directory gone) instead of rediscovering
# that same fact on every retry.
#
# MAX_CHUNK_RETRY_ATTEMPTS — hard ceiling on write attempts for one chunk.
# The for-loop this bounds cannot retry forever by construction, unlike the
# pre-fix version which had no loop bound at all.
MAX_CHUNK_RETRY_ATTEMPTS = 5

# CHUNK_RETRY_BASE_DELAY_SECONDS / CHUNK_RETRY_MAX_DELAY_SECONDS — standard
# doubling-with-cap backoff: delay = min(cap, base * 2**(attempt-1)), same
# shape as TCP retransmission timers and AWS SDK defaults. With these
# defaults, worst-case total retry time for one chunk before giving up is
# 0.5+1+2+4+8 = 15.5s, not 7+ minutes.
CHUNK_RETRY_BASE_DELAY_SECONDS = 0.5
CHUNK_RETRY_MAX_DELAY_SECONDS = 8.0


# ── Section 7E (v25.7E) — Sender-Side Proof-Based Readiness Gate ───────────
# Companion: MPSAS_Concurrency_Fix_Developer_Guide.docx, Section 2.2. Root
# cause: the sender's chunk-read workers used to open the source file the
# instant watchdog's Created event fired, before an external writer had
# released its handle — on Windows this produced a sharing violation on
# every concurrent chunk-read attempt simultaneously (0/103 chunks, Test
# #2). This gate sits between duplicate-detection and dispatch
# (watcher.py's _trigger_sync) and is deliberately dispatch-time-only
# (O(1) per file, never O(chunks) — see the guide's Section 7 caution
# against moving any part of it inside the chunk ThreadPoolExecutor loop).
# Reuses config.is_huge_payload() (Section 5C‑i) as the router — no new
# size threshold is introduced here.
#
# READINESS_STABILITY_POLL_SECONDS / READINESS_STABILITY_MAX_CHECKS —
# Layer 2a's size/mtime stability pre-filter for huge files. A file is
# "stable" once two consecutive polls, POLL_SECONDS apart, see an
# unchanged size and mtime. Capped at MAX_CHECKS polls (~3s worst case)
# so a genuinely slow external writer cannot stall dispatch forever — this
# is a pre-filter, not a hard gate; Layer 2c's per-chunk retry is the real
# safety net for anything that slips past it.
READINESS_STABILITY_POLL_SECONDS = 0.3
READINESS_STABILITY_MAX_CHECKS = 10

# READINESS_PROBE_RETRY_ATTEMPTS / READINESS_PROBE_RETRY_DELAY_SECONDS —
# Layer 2b's exclusive-open proof probe (Windows only — see the guide's
# caution that this is not a reliable signal on POSIX, where mandatory
# locks aren't enforced by default). A handful of quick retries absorbs
# the common case of an external writer releasing its handle within a
# second or so of the Created event, without materially adding to
# per-file dispatch latency.
READINESS_PROBE_RETRY_ATTEMPTS = 6
READINESS_PROBE_RETRY_DELAY_SECONDS = 0.5

# READINESS_GATE_MAX_SECONDS — hard ceiling on total time spent in the
# huge-file gate (Layer 2a + 2b combined) before falling through to
# dispatch regardless of proof state. Matches Section 4's acceptance
# criterion of "+1-3s typical, <=12s worst case, once per file."
READINESS_GATE_MAX_SECONDS = 12.0

# ── Section 7E — Receiver-Side Staging Filename ─────────────────────────
# Companion guide Section 2.1 ("Receiver Side — Structural Elimination").
# Downloaded chunks are pre-allocated and written under this suffix, never
# the file's real, final name, for the entire download duration. Only
# after every chunk lands and the whole-file checksum verifies does a
# single atomic os.replace(staging, final) make the real name appear —
# closing the receiver-side "half-written file visible under its real
# name" exposure identified in the same review as the sender-side race.
STAGING_FILE_SUFFIX = ".mpsas-part"


# ── ISSUE 1 FIX — Surgery 1 ─────────────────────────────────────────────────
# Bounded wait for a Transfer entry's "ready" event (see state.py
# get_or_create_ready_event). Not a guess about ordinary timing anymore —
# the download thread now blocks on a real signal instead of polling once —
# this timeout only fires for the genuinely-abnormal case where the entry
# never arrives at all (e.g. the file really was deleted mid-transfer).
# 60s is comfortably longer than any observed worker backlog under the
# 261-file/45s burst that originally exposed this bug, while still bounded
# so a truly-missing entry doesn't hang a download thread forever.
RETRY_WAIT_SECONDS = 60

CPU_CORES     = psutil.cpu_count(logical=False) or 2
LOGICAL_CORES = psutil.cpu_count() or 4

DYNAMIC_MAX_LANES  = max(4, min(16, CPU_CORES * 2))

# ── Section 1 — Dynamic Multi-Gate Throttling: vocabulary & hard rules ─────
# Per MPSAS_Dynamic_MultiGate_Developer_Guide.docx, Section 1. This block
# introduces ONLY the shared vocabulary/constants that Sections 2-4 build
# on. [STALE COMMENT, CORRECTED] Originally said DYNAMIC_MAX_LANES above
# "remains the live value ... until Section 4 wires
# throttle_monitor.get_gate4_limit() in as its replacement" — Section 4
# has since landed (see sync_engine/__init__.py's own comment: "DYNAMIC_
# MAX_LANES above is now only the startup value ... the live concurrency
# source is Gate 4's derived value"). DYNAMIC_MAX_LANES below is now only
# state.py's initial TRANSFER_SEMAPHORE size at import time, before the
# monitor's first tick overwrites it via resize_transfer_semaphore(
# get_gate4_limit()) — not the ongoing live value.
#
# GATE_NAMES is the canonical, ordered vocabulary for the five-gate chain
# (guide 1.4/1.5). Order matters: it is the evaluation order, cheapest/
# most-authoritative checks first, concurrency always last and derived.
#   0 admission    — CPU %, RAM % (soft AIMD, every monitor tick)
#   1 bandwidth    — achieved MB/s, measured not rated (soft AIMD, every tick)
#   2 disk_io      — achieved read/write MB/s + queue depth (soft AIMD, every tick)
#   3 api_quota    — Drive/Firebase response headers, 429/503 (authoritative/hard, per API call)
#   4 concurrency  — derived = min(gate0, gate1, gate2, gate3, fleet_lease) (every tick)
GATE_NAMES = ("admission", "bandwidth", "disk_io", "api_quota", "concurrency")

# Non-negotiable success criteria (guide, "success criteria" table). Recorded
# here as the reference baseline for every later section's testing (guide
# 4.4) — Section 1 does not enforce them in code; enforcing the throughput
# floor specifically is Section 4.3's job.
#   - Small-file burst throughput: sustain or beat 9,000-11,000 files/hour
#     on the same hardware.
#   - Success rate (no retry/warning): must not drop from current measured rate.
#   - Accuracy (chunk hash verify pass): must not drop from current measured rate.
#   - Huge single-payload throughput: must not drop from current measured MB/s.
#   - Mixed device specs: no starving low-spec devices, no capping high-spec
#     devices below their hardware capability.
# CAUTION (guide 4.7): decrease is always the safe/fast direction, increase
# is the cautious/slow direction — any future change inverting that
# asymmetry is moving away from this design, not improving it.

# ── ISSUE 1 FIX — Surgery 3 (optional, throughput) ──────────────────────────
# Number of parallel Transfer-queue merge workers (stream_bridge.py). Sized
# from CPU_CORES/DYNAMIC_MAX_LANES rather than a bare hardcoded constant, so
# it scales with the same hardware-awareness the rest of the package already
# uses. Kept modest (2-6) because these workers do fast in-memory dict merges
# under a lock, not CPU-bound work — more than a handful buys nothing and
# just adds threads to reason about.
TRANSFER_QUEUE_WORKERS = max(2, min(6, CPU_CORES))

# ── Section 7C (v25.7C) — Exploratory Headroom Probe (anti-endogeneity) ─────
# Companion: MPSAS_Section7_Split_Developer_Guide.docx, 7C.2. Closes the
# residual self-confirmation gap left after 7A/7B: a gate's AIMD current_
# limit only grows when a recent window is clean AND full, so a genuinely
# low-traffic device can take longer to accumulate a full clean window than
# a busier one — the same self-confirming trap 7A already fixed for the
# common case, at a smaller scale. Mirrors TCP slow-start and 6B's own
# keepalive-probe precedent: try a bounded amount more, on a fixed
# schedule, and let the EXISTING decrease machinery (guide 2.5) revert it
# if it wasn't actually safe. Values below are guide-specified verbatim
# (7C.2), not independently hand-picked by this implementation.
SMALL_POOL_PROBE_MULTIPLIER = 2       # try double the current ceiling, capped below
SMALL_POOL_PROBE_INTERVAL_TICKS = 12  # how often to attempt a probe (~60s @ 5s ticks)
SMALL_POOL_PROBE_MAX_ABS = 32         # absolute cap on any single probe's size

# ── One-time module-load record ─────────────────────────────────────────────
# This block runs exactly once, the first time anything imports
# sync_engine.config (Python caches the module after that), so it is safe to
# log at INFO here without any risk of it repeating/flooding the log later.
# It gives a single, easy-to-find "here's what this run's environment looked
# like" anchor at the very top of every session's log file.
log.section("sync_engine.config loaded")
log.info(f"[Config] APP_DIR        = {APP_DIR}")
log.info(f"[Config] SERVER_DIR     = {SERVER_DIR} (exists={SERVER_DIR.exists()})")
log.info(f"[Config] FIREBASE_KEY   = {FIREBASE_KEY} (exists={FIREBASE_KEY.exists()})")
log.info(f"[Config] FIREBASE_URL   = {FIREBASE_URL}")
log.info(f"[Config] CLIENT_SECRETS = {CLIENT_SECRETS} (exists={CLIENT_SECRETS.exists()})")
log.info(f"[Config] TOKEN_FILE     = {TOKEN_FILE} (exists={TOKEN_FILE.exists()})")
log.info(f"[Config] DRIVE_FOLDER_ID= {DRIVE_FOLDER_ID}")
log.info(f"[Config] CHUNK_SIZE     = {CHUNK_SIZE} bytes ({CHUNK_SIZE // (1024*1024)} MB)")
log.info(f"[Config] TRANSFER_TIMEOUT = {TRANSFER_TIMEOUT}s")
log.info(f"[Config] CPU_CORES(physical)={CPU_CORES}  LOGICAL_CORES={LOGICAL_CORES}  "
         f"DYNAMIC_MAX_LANES={DYNAMIC_MAX_LANES}")
log.info(f"[Config] RETRY_WAIT_SECONDS={RETRY_WAIT_SECONDS}  "
         f"TRANSFER_QUEUE_WORKERS={TRANSFER_QUEUE_WORKERS}  (Issue 1 fix)")
log.info(f"[Config] GATE_NAMES={GATE_NAMES}  (MultiGate Section 1 — vocabulary; "
         f"live concurrency source is Gate 4's derived value via "
         f"get_gate4_limit(), not DYNAMIC_MAX_LANES — Section 4 landed, "
         f"see sync_engine/__init__.py)")
log.info(f"[Config] LARGE_PAYLOAD_CALIBRATION_MB={LARGE_PAYLOAD_CALIBRATION_MB}  "
         f"ROLLING_LARGE_BASELINE_WINDOW_SECONDS={ROLLING_LARGE_BASELINE_WINDOW_SECONDS}  "
         f"(Section 5C‑ii)")
log.info(f"[Config] HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD={HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD}  "
         f"LARGE_PAYLOAD_POOL_RESERVE_PCT={LARGE_PAYLOAD_POOL_RESERVE_PCT}  "
         f"(Section 5C‑i)")
log.info(f"[Config] EWMA_ALPHA_P95={EWMA_ALPHA_P95}  "
         f"BANDWIDTH_PROBE_INTERVAL_SECONDS={BANDWIDTH_PROBE_INTERVAL_SECONDS}  "
         f"(Section 6A/6B)")
log.info(f"[Config] MAX_CHUNK_RETRY_ATTEMPTS={MAX_CHUNK_RETRY_ATTEMPTS}  "
         f"CHUNK_RETRY_BASE_DELAY_SECONDS={CHUNK_RETRY_BASE_DELAY_SECONDS}  "
         f"CHUNK_RETRY_MAX_DELAY_SECONDS={CHUNK_RETRY_MAX_DELAY_SECONDS}  "
         f"(Section 6C)")
log.info(f"[Config] SMALL_POOL_PROBE_MULTIPLIER={SMALL_POOL_PROBE_MULTIPLIER}  "
         f"SMALL_POOL_PROBE_INTERVAL_TICKS={SMALL_POOL_PROBE_INTERVAL_TICKS}  "
         f"SMALL_POOL_PROBE_MAX_ABS={SMALL_POOL_PROBE_MAX_ABS}  "
         f"(Section 7C)")
log.info(f"[Config] READINESS_STABILITY_POLL_SECONDS={READINESS_STABILITY_POLL_SECONDS}  "
         f"READINESS_STABILITY_MAX_CHECKS={READINESS_STABILITY_MAX_CHECKS}  "
         f"READINESS_PROBE_RETRY_ATTEMPTS={READINESS_PROBE_RETRY_ATTEMPTS}  "
         f"READINESS_PROBE_RETRY_DELAY_SECONDS={READINESS_PROBE_RETRY_DELAY_SECONDS}  "
         f"READINESS_GATE_MAX_SECONDS={READINESS_GATE_MAX_SECONDS}  "
         f"STAGING_FILE_SUFFIX={STAGING_FILE_SUFFIX!r}  (Section 7E)")
