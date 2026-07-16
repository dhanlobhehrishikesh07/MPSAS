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

# ── Section 5B (v25.5B) — Units Correctness & Lane Derivation ──────────────
# Companion: MPSAS_Section5_RootCause_Developer_Guide.docx, Section 5B.
# target_seconds_per_chunk() is the ONE place that decides how many seconds
# a single chunk transfer is allowed to take before it's counted as "too
# slow" for lane-derivation purposes (gate.rate_to_lanes(), 5B.2/5B.3).
#
# Root-cause reason this must be derived, never hand-picked per gate
# (5B.2): a Gate's own AIMD DECREASE check (gate.py Gate.evaluate()) fires
# when p95 latency exceeds that SAME gate's latency_threshold_ms. If
# target_seconds_per_chunk were picked independently of that threshold,
# the lane-count formula could recommend a concurrency level the gate's
# own AIMD check would immediately flag as "too slow" — producing an
# increase/decrease oscillation between the lane formula and the AIMD
# check fighting each other every tick. Deriving one from the other in a
# single function closes that off structurally instead of relying on
# whoever tunes either number remembering to keep them in sync by hand.
#
# TARGET_CHUNK_LATENCY_MARGIN < 1.0 is deliberate headroom, not a second
# threshold: a chunk that takes the gate's FULL latency_threshold_ms would
# already be sitting right at the AIMD trip point with zero margin for
# per-request jitter. Targeting a fraction of the threshold means a lane
# count derived "for the current bandwidth" still finishes comfortably
# inside the window that keeps that same gate's AIMD check clean, rather
# than chronically flirting with a self-inflicted DECREASE.
TARGET_CHUNK_LATENCY_MARGIN = 0.7   # target = 70% of the gate's own threshold


def target_seconds_per_chunk(latency_threshold_ms: float,
                              margin: float = TARGET_CHUNK_LATENCY_MARGIN) -> float:
    """5B.2 — the single, reusable derivation every caller must use instead
    of hand-picking a per-gate "target seconds" number. Returns the number
    of seconds a chunk transfer should target so it finishes comfortably
    inside latency_threshold_ms (the same Gate instance's own AIMD trip
    point — see gate.Gate.latency_threshold_ms), never picked independently
    of it.

    latency_threshold_ms is intentionally a parameter, not read from a
    global — different gates (bandwidth vs disk_io) may be constructed
    with different latency_threshold_ms values by calibration.py in a
    future revision, and this function must keep working correctly for
    each of them without a global to drift out of sync. Always call it
    with the specific Gate's own .latency_threshold_ms, never a
    hardcoded 5000.0.
    """
    if latency_threshold_ms is None or latency_threshold_ms <= 0:
        log.warning(f"[Config] target_seconds_per_chunk: non-positive "
                    f"latency_threshold_ms={latency_threshold_ms!r} — "
                    f"returning 0.0 (caller's rate_to_lanes() will "
                    f"correctly derive 0 lanes rather than dividing by/"
                    f"multiplying with a nonsensical negative duration)")
        return 0.0
    return (latency_threshold_ms / 1000.0) * margin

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
# introduces ONLY the shared vocabulary/constants that Sections 2-4 will
# build on. It changes NO runtime behavior: DYNAMIC_MAX_LANES above remains
# the live value read by state.py's TRANSFER_SEMAPHORE until Section 4
# wires throttle_monitor.get_gate4_limit() in as its replacement. Nothing
# in this file (or the new sync_engine/gate.py module) is imported by any
# other module yet.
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
log.info(f"[Config] GATE_NAMES={GATE_NAMES}  (MultiGate Section 1 — vocabulary only, "
         f"DYNAMIC_MAX_LANES still authoritative until Section 4)")
log.info(f"[Config] LARGE_PAYLOAD_CALIBRATION_MB={LARGE_PAYLOAD_CALIBRATION_MB}  "
         f"ROLLING_LARGE_BASELINE_WINDOW_SECONDS={ROLLING_LARGE_BASELINE_WINDOW_SECONDS}  "
         f"(Section 5C‑ii)")
log.info(f"[Config] HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD={HUGE_PAYLOAD_CHUNK_RATIO_THRESHOLD}  "
         f"LARGE_PAYLOAD_POOL_RESERVE_PCT={LARGE_PAYLOAD_POOL_RESERVE_PCT}  "
         f"(Section 5C‑i)")
