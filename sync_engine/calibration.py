"""
sync_engine.calibration
───────────────────────
Layer L1 — Shared client-adjacent logic. Section 2 of
MPSAS_Dynamic_MultiGate_Developer_Guide.docx ("Per-Device Gates & Calibration").

Implements guide 2.3 (safety-ceiling formulas) and 2.4 (startup calibration
pass): measures this device's own CPU/RAM, Drive bandwidth, and disk I/O
once, then builds the three local AIMD Gate objects (admission, bandwidth,
disk_io) from those measurements — never from a hand-picked constant (guide
1.2). Gate 3 (api_quota) is authoritative/per-call, not calibrated here
(guide 2.3), and Gate 4 (concurrency) is derived, not built here either —
both stay Section 3/4 work.

Wired into app startup in this release. run_startup_calibration() is
called via state.initialize_local_gates(), which throttle_monitor.py's
start_monitor() calls at the start of every monitor run — and
threads.py:81 calls start_monitor() unconditionally on every server
start. So this runs once per process start, before the tick loop's
first iteration, exactly per guide 2.4's intent.

PENDING (see run_startup_calibration()'s own docstring below): the one
real production call site, state.py:313, calls run_startup_calibration()
with no `project` argument, so _fleet_cooldown_active() always evaluates
with project=None and always returns False in practice — "don't
calibrate under fleet load" is not actually enforced yet, only wired to
be enforceable once a caller supplies a real project.

CAUTION — never use an instantaneous reading for a ceiling (guide, Section 2
caution box): every measurement below is either an idle-window average
(CPU/RAM) or a median-of-N-trials (bandwidth) or a single sustained-transfer
measurement (disk) — never a single momentary spike.

CAUTION — don't calibrate under fleet load (guide, Section 2 caution box):
_fleet_cooldown_active() now calls fleet_client.is_global_cooldown_active()
(Section 3, MPSAS v25.3) instead of an unconditional-False stub — see the
docstring on _fleet_cooldown_active() below for the one thing that's still
a judgment call about it (which `project` to check).

── Section 5A (v25.5A) — Calibration Correctness ───────────────────────────
Companion: MPSAS_Section5_RootCause_Developer_Guide.docx, Section 5A. Root
cause: bandwidth_floor was set equal to bandwidth_ceiling, and disk_floor
was set equal to disk_ceiling — both gates started at floor=ceiling, so
Gate.evaluate()'s decrease line, max(self.floor, self.current_limit *
self.decrease_factor), had nowhere below the starting point to fall to. A
gate built this way is architecturally incapable of ever decreasing.

This is not a per-gate hand patch. Two structural changes fix the
calibration *pattern* itself, so every gate it produces — today's three
and any future one — gets a valid, non-collapsed [floor, ceiling] range:

  1. Capture variance, not just one statistic. Bandwidth already ran 3
     trials and took the median for the ceiling; it now also keeps the
     minimum observed trial. Disk previously ran a SINGLE trial (no
     median, no variance at all) — brought up to the same multi-trial
     pattern bandwidth uses.
  2. Derive the floor from that measured variance AND from the gate's own
     decrease_factor via the new derive_floor() below, instead of ever
     setting floor = ceiling again. admission_floor already came from a
     genuinely different formula and is untouched — the audit confirmed
     it was the one gate that actually had room to move.

Also fixes the undersized calibration probe (audit item 4): the bandwidth
blob now tracks CHUNK_SIZE (sync_engine.config) — the size production
code actually transfers — instead of a fixed, much-smaller 2MB probe, and
the trial count is now confidence-based (stops once the coefficient of
variation across samples is low enough, up to a bounded maximum) rather
than a fixed 3.

Scope discipline (5A.4): this section changes FLOORS ONLY. Every
safety_ceiling formula (compute_admission_ceiling / compute_bandwidth_
ceiling / compute_disk_ceiling below) is byte-for-byte unchanged from
v25.4E — the AIMD climb toward the ceiling, and therefore peak achievable
throughput, is unaffected by this release. Nothing downstream
(throttle_monitor.py, transfer.py) changes yet — that is 5B (units
correctness / lane derivation), which depends on these corrected floors
existing first. See CHANGES_v25.5A.md for the full root-cause/fix/files
table and the interconnection notes for 5B-5F.

── Section 5C‑ii (v25.5C‑ii) — Real Baseline & Rolling Corroboration ───────
Companion: MPSAS_Section5C_Split_Developer_Guide.docx, Section 5C‑ii. Root
cause: throttle_monitor.BASELINE_MBPS_LARGE was `None` — not a wrong
number, no number at all — so check_mbps_floor() returned "not triggered"
unconditionally. That branch was coded and wired but structurally
incapable of ever firing. The naive fix (hardcode the one figure a past
test run happened to observe) would be worse than the None it replaces:
it's specific to that run's network/hardware and would false-positive on
a slower link or false-negative on a faster one the moment conditions
differ. The gap was the absence of a per-device measurement, not the
absence of a constant.

Fix, in two parts, both reusing patterns this file already established
rather than inventing new ones:

  1. `_sample_large_payload_baseline()` — a fresh, per-device measurement
     at every calibration pass, using the exact same confidence-based
     multi-trial protocol (_confidence_met(), MIN/MAX_CALIBRATION_TRIALS,
     CALIBRATION_CV_THRESHOLD) 5A already introduced for bandwidth/disk —
     the only thing that differs is the probe size
     (config.LARGE_PAYLOAD_CALIBRATION_MB, several chunks instead of one,
     so the probe is shaped like a huge single payload rather than
     ordinary small-file traffic — same "measure at the size production
     code actually uses" logic 5A.3 applied to the small-file probe).
  2. `derive_large_payload_baseline()` — reuses `derive_floor()` (5A.2)
     rather than a new formula: picks the bottleneck direction (same
     "smaller of the two measured directions" logic
     compute_bandwidth_ceiling() already uses), takes its median as an
     informal ceiling, and derives a conservative floor from that
     direction's real observed variance.

This module computes and returns the FRESH-CALIBRATION half of
BASELINE_MBPS_LARGE only. The independent rolling-window corroboration
(5C‑ii.2 bullet 3: "a rolling learned baseline computed from real
successful large-transfer throughput over the trailing 30-60 minutes")
is computed from LIVE production traffic, which this module — calibration
time, before any transfers have happened — has no access to; that half,
and the "use whichever is more conservative" combination (5C‑ii.2 bullet
4), live in throttle_monitor.py (state.py carries this module's fresh
reading across the layer boundary — see state.get_local_baseline_mbps_
large()). Never wired into any semaphore or lane-count sizing here — that
consumption is 5C‑i, which runs after this ships and needs a real number
as input rather than a None placeholder.

── Section 5B‑ii (v25.5B‑ii) — Dynamic BDP-Based Lane Derivation
   (regression fix for 5B) ──────────────────────────────────────────────
Companion: MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx.
gate.bdp_lanes() (5B‑ii, gate.py) needs a live p95_latency_seconds
reading for the bandwidth/disk_io gates every tick, but a rolling window
needs samples before it means anything — and a device that hasn't
transferred anything yet has none. Closed the same way TCP slow-start
does: run_startup_calibration() now calls derive_bootstrap_p95_seconds()
(below) to reconstruct a genuine completion-time reading from THIS
pass's own bandwidth/disk trials (reusing the exact same samples already
gathered for floor/ceiling derivation — no fourth kind of probe invented)
and feeds it into each Gate's new seed_bootstrap() before the gates dict
is returned. Once a gate's rolling window fills with real traffic
samples, Gate.current_p95_latency_seconds() automatically hands control
over from this seed to the live reading — see that method's docstring.
"""
import os
import random
import statistics
import tempfile
import time
import uuid

import debug_logger as log
from .config import SERVER_DIR, LOGICAL_CORES, CHUNK_SIZE, LARGE_PAYLOAD_CALIBRATION_MB, EWMA_ALPHA_P95
from .gate import Gate, RATE_UNIT_MBPS, RATE_UNIT_MB_PER_SEC, rate_to_bytes_per_sec
from .utils import _get_system_headroom

# ── Calibration protocol constants (guide 2.4) ──────────────────────────────
CPU_RAM_IDLE_WINDOW_SECONDS = 2        # "2-second idle window"
DISK_TEST_MB                = 50       # "throwaway 50MB temp file"

# ── Section 5A additions — confidence-based trial protocol ─────────────────
# Replaces the old fixed BANDWIDTH_TRIALS = 3. MIN_CALIBRATION_TRIALS keeps
# the guide's original "3 times" as a floor on trial count (never measure
# less than this); MAX_CALIBRATION_TRIALS bounds how far a noisy link/disk
# can push the trial count up (5A.2 caution: "more confidence costs
# startup time; do not raise it past a real device's boot budget"). Both
# bandwidth and disk now share this same protocol via _confidence_met().
MIN_CALIBRATION_TRIALS = 3
MAX_CALIBRATION_TRIALS = 7
# Coefficient of variation (stdev / mean) at or below this is "confident
# enough" to stop early — a stable link/disk gets measured quickly, a
# noisy one gets measured more before its median/min are trusted.
CALIBRATION_CV_THRESHOLD = 0.15

# guide 2.2/2.5's Gate.decrease_factor default (gate.py) — calibration.py
# does not override decrease_factor when constructing the admission/
# bandwidth/disk_io Gate objects below, so this MUST match Gate.__init__'s
# own default. derive_floor() takes gate_decrease_factor as an explicit
# argument specifically so a future gate constructed with a non-default
# decrease_factor is never silently floored using the wrong number.
DEFAULT_GATE_DECREASE_FACTOR = 0.5


def _calibration_blob_mb() -> int:
    """5A.3 root-cause fix (audit item 4): the bandwidth probe measured
    6.52 Mbps (~0.8 MB/s) at startup against a fixed 2MB blob, while that
    same run's real sustained large-chunk transfers achieved 2.45-4.59
    MB/s — a 2MB probe does not exercise the same transfer profile as a
    CHUNK_SIZE (10MB) transfer (different TCP ramp-up, different
    per-request overhead ratio). Root-cause fix: calibrate at the size
    production code actually uses. Deriving this from CHUNK_SIZE directly
    (rather than a second hardcoded constant) means a future CHUNK_SIZE
    change automatically keeps the probe honest — CAUTION (5F consolidated
    reference): treat any CHUNK_SIZE change as a forced recalibration.
    """
    return max(1, CHUNK_SIZE // (1024 * 1024))


def _confidence_met(samples, cv_threshold: float = CALIBRATION_CV_THRESHOLD) -> bool:
    """5A.2/5A.3: true once `samples` is stable enough that another trial
    is unlikely to move the median/min meaningfully. Coefficient of
    variation (stdev/mean) is scale-independent, so the same threshold
    works for Mbps and MB/s alike. Needs at least 2 samples to compute a
    stdev at all — with fewer than that, confidence is never met and the
    caller keeps trialing (up to MAX_CALIBRATION_TRIALS)."""
    if len(samples) < 2:
        return False
    mean = statistics.mean(samples)
    if mean <= 0:
        return False
    cv = statistics.stdev(samples) / mean
    return cv <= cv_threshold


def derive_floor(samples, ceiling: float,
                  gate_decrease_factor: float = DEFAULT_GATE_DECREASE_FACTOR) -> float:
    """5A.2 — THE root-cause fix. Replaces every `floor = ceiling` call
    site in this module. Computes a gate's floor from a structural
    invariant that must hold regardless of hardware, network, or which
    gate it is:

        floor <= ceiling * gate_decrease_factor

    If that invariant does not hold, Gate.evaluate()'s decrease line
    (max(self.floor, self.current_limit * self.decrease_factor)) has
    nothing below the starting point to fall to — exactly today's bug,
    generalized into a rule instead of a per-gate accident.

    Two-step derivation, in order:
      1. Start from real measured variance: the worst (minimum) trial
         actually observed during calibration. This is "start
         conservative" (guide 2.4) using genuine data, not a guess.
      2. Clamp that down — never up — to the invariant ceiling
         (ceiling * gate_decrease_factor) if the observed variance alone
         isn't conservative enough to satisfy it on its own.

    `samples` may be empty (e.g. every calibration trial for this
    resource failed) — in that case there is no measured variance to
    start from, so the invariant alone defines the floor; this is still
    the same formula, not a fallback hand-picked fraction.

    Works identically for bandwidth, disk_io, or any future gate that
    calls it — nothing here is resource-specific. That genericity is the
    point: a hypothetical Gate 5 added later, built on this same
    calibration pattern, gets a valid floor automatically instead of
    reproducing this bug.
    """
    invariant_ceiling = ceiling * gate_decrease_factor
    if not samples:
        log.debug(f"[Calibration] derive_floor: no samples — floor derived "
                  f"purely from invariant ceiling*decrease_factor "
                  f"({ceiling:.3f}*{gate_decrease_factor:.3f}="
                  f"{invariant_ceiling:.3f})")
        return max(0.0, invariant_ceiling)
    observed_min = min(samples)
    floor = min(observed_min, invariant_ceiling)
    if floor < observed_min:
        log.debug(f"[Calibration] derive_floor: observed_min "
                  f"({observed_min:.3f}) exceeds the invariant ceiling "
                  f"({invariant_ceiling:.3f}) — clamping floor down to the "
                  f"invariant rather than trusting a variance sample that's "
                  f"too high to leave DECREASE any room to work")
    return max(0.0, floor)


def derive_bootstrap_p95_seconds(rate_samples, probe_mb: float,
                                  unit: str) -> float:
    """5B‑ii.2.4 — the calibration-side half of the bdp_lanes() cold-start
    bootstrap. gate.Gate.seed_bootstrap() needs a p95_latency_seconds
    reading; this reconstructs one from calibration trials that are
    ALREADY computed and already logged (per the 5B‑ii guide's own
    instruction not to invent a second calibration convention) rather
    than running a fourth kind of probe.

    Every bandwidth/disk trial this module runs records a rate sample as
    probe_size / elapsed — e.g. _sample_bandwidth_baseline()'s
    `up_mbps = (blob_mb * 8) / up_elapsed`. That means elapsed is exactly
    recoverable from the rate sample and the known probe size:
    elapsed = probe_size / rate. Doing that recovery here, for every
    trial, and taking the p95 (worst-case-but-one, matching gate.py's own
    _percentile(..., 95) convention used by evaluate()) gives a genuine
    observed completion-time distribution to seed with — not merely the
    algebraic inverse of the median rate (which would trivially always
    imply exactly 1.0 lane and defeat the point of bootstrapping at all).

    `rate_samples` — the raw per-trial rate list already returned by
        _sample_bandwidth_baseline()/_sample_disk_baseline() (Mbps or
        MB/s, matching `unit`).
    `probe_mb` — the probe size those trials transferred, in MB
        (_calibration_blob_mb() for bandwidth, DISK_TEST_MB for disk) —
        NOT config.CHUNK_SIZE; bdp_lanes() itself divides by
        config.CHUNK_SIZE later, this function only needs to recover
        elapsed seconds for the probe that was actually run.
    `unit` — gate.RATE_UNIT_MBPS or gate.RATE_UNIT_MB_PER_SEC, so the
        elapsed-time recovery uses the same units the samples were
        recorded in.

    Returns 0.0 (not None) if there are no usable samples — callers
    should treat 0.0 the same way Gate.seed_bootstrap() already does
    (silently ignored, non-positive value).
    """
    if not rate_samples or not probe_mb or probe_mb <= 0:
        return 0.0
    probe_bytes = probe_mb * 1024 * 1024
    elapsed_samples = []
    for rate in rate_samples:
        if rate is None or rate <= 0:
            continue
        rate_bytes_per_sec = rate_to_bytes_per_sec(rate, unit)
        if rate_bytes_per_sec > 0:
            elapsed_samples.append(probe_bytes / rate_bytes_per_sec)
    if not elapsed_samples:
        return 0.0
    ordered = sorted(elapsed_samples)
    if len(ordered) == 1:
        return ordered[0]
    idx = max(0, min(len(ordered) - 1, -(-(len(ordered) * 95) // 100) - 1))
    return ordered[int(idx)]

# ── Safety-ceiling formula inputs (guide 2.3) ───────────────────────────────
# RAM headroom to leave untouched — "never compute against 100% free RAM".
# Guide gives a 15-20% range; this uses the conservative (larger-reserve)
# edge of that range, matching "start conservative" throughout the guide.
RAM_HEADROOM_RESERVE_PCT = 0.20

# guide 2.3's admission formula divides ram_available_mb by
# avg_worker_mb_footprint, but the guide never states that footprint value.
# This is an ESTIMATE, not a measurement — flagged clearly so Section 4
# testing (guide 4.4) replaces it with a real measured number rather than
# leaving a guess baked in permanently. Based on CHUNK_SIZE (10MB) plus
# reasonable per-thread/library overhead for a Drive-upload worker.
AVG_WORKER_MB_FOOTPRINT_ESTIMATE = 50  # MB — TODO(Section 4): replace with a
                                        # real measurement from the test
                                        # protocol (guide 4.4), not a guess.

# guide 2.3's disk formula: "capped so free disk space isn't exhausted
# mid-transfer (reserve >= 2x the largest expected file)".
DISK_RESERVE_MULTIPLIER = 2


def _fleet_cooldown_active(project: str = None) -> bool:
    """guide 2.4/Section 2 caution box, now backed by Section 3's real
    Fleet Coordination Layer (fleet_client.is_global_cooldown_active).

    JUDGMENT CALL — `project` scoping: calibration measures this DEVICE's
    resources (CPU/RAM/disk/bandwidth), not any one MPSAS project's, but
    fleet_client's cooldown flag is scoped per-project (guide 3.2, "so
    unrelated projects never throttle each other" — see fleet_client.py's
    own JUDGMENT CALL note on this same ambiguity). A device calibrating at
    startup, before any project context is available, has no single
    project to check. Rather than guess, this stays conservative: if
    `project` isn't supplied, this returns False — IDENTICAL to the old
    stub's behavior.

    PENDING: the wiring to make this a real check is done (this function
    really does call fleet_client.is_global_cooldown_active(project) when
    given one), but nothing supplies `project` yet. throttle_monitor.py
    (an L4 module, which — unlike this L1 module — is allowed to know
    which project(s) a device is actively syncing) is the natural future
    caller of run_startup_calibration(project=...), but state.py:313, the
    one real production call site, still calls it with no arguments. So
    in practice this always returns False today — functionally the same
    stub it replaces, only the plumbing for a real check is in place.
    """
    if not project:
        return False
    from . import fleet_client
    return fleet_client.is_global_cooldown_active(project)


def _sample_cpu_ram_baseline(window_seconds: float = CPU_RAM_IDLE_WINDOW_SECONDS):
    """guide 2.4: 'sample psutil.cpu_percent() and virtual_memory() over a
    2-second idle window.' Returns (cpu_pct, mem_pct, ram_available_mb)."""
    import psutil
    log.debug(f"[Calibration] CPU/RAM baseline: sampling over "
              f"{window_seconds}s idle window ...")
    t0 = time.monotonic()
    # cpu_percent(interval=...) blocks for the interval and returns the
    # average over that window — exactly the "idle window" the guide asks
    # for, not an instantaneous read (Section 2 caution box).
    cpu_pct = psutil.cpu_percent(interval=window_seconds)
    vm = psutil.virtual_memory()
    mem_pct = vm.percent
    ram_available_mb = vm.available / (1024 * 1024)
    elapsed = time.monotonic() - t0
    log.debug(f"[Calibration] CPU/RAM baseline done in {elapsed:.2f}s: "
              f"cpu={cpu_pct:.1f}% mem={mem_pct:.1f}% "
              f"ram_available={ram_available_mb:.1f}MB")
    return cpu_pct, mem_pct, ram_available_mb


def _sample_bandwidth_baseline(min_trials: int = MIN_CALIBRATION_TRIALS,
                                max_trials: int = MAX_CALIBRATION_TRIALS,
                                cv_threshold: float = CALIBRATION_CV_THRESHOLD,
                                blob_mb: int = None):
    """guide 2.4 + Section 5A (5A.2, 5A.3): upload+download a blob to Drive
    repeatedly, take the median for the ceiling (not average — one bad
    sample shouldn't skew the baseline) AND keep every sample so the
    caller can derive a real floor from observed variance (5A.2) instead
    of reusing the ceiling.

    5A.3 root-cause fix: `blob_mb` now defaults to _calibration_blob_mb()
    (tracks CHUNK_SIZE) instead of a fixed 2MB probe, so the probe
    exercises the same transfer profile production code actually uses.

    5A.2 root-cause fix: `trials` is no longer a fixed 3 — this runs at
    least `min_trials`, then keeps going up to `max_trials` until both the
    upload and download sample sets are confident (low coefficient of
    variation, see _confidence_met()). A stable link stops early; a noisy
    one gets measured more before its median/min are trusted.

    Returns (up_median, up_samples, down_median, down_samples), or
    (None, None, None, None) if Drive is unavailable (no network / bad
    credentials at this moment — calibration must not crash app startup
    over a transient Drive issue; the caller falls back to a conservative
    default and logs a WARNING).
    """
    from .drive_client import (
        get_drive_service, drive_upload_chunk, drive_download_chunk,
        drive_delete_file,
    )

    if blob_mb is None:
        blob_mb = _calibration_blob_mb()
    blob = os.urandom(blob_mb * 1024 * 1024)
    upload_mbps_samples = []
    download_mbps_samples = []

    try:
        service = get_drive_service()
    except Exception as e:
        log.warning(f"[Calibration] Bandwidth baseline: could not obtain "
                    f"Drive service ({e}) — skipping, caller will use a "
                    f"conservative fallback")
        return None, None, None, None

    for trial in range(1, max_trials + 1):
        chunk_name = f"_mpsas_calibration_{uuid.uuid4().hex}.bin"
        gdrive_id = None
        try:
            t0 = time.monotonic()
            gdrive_id = drive_upload_chunk(service, blob, chunk_name)
            up_elapsed = time.monotonic() - t0
            if gdrive_id and up_elapsed > 0:
                up_mbps = (blob_mb * 8) / up_elapsed  # MB -> Mb, / seconds
                upload_mbps_samples.append(up_mbps)
                log.debug(f"[Calibration] Bandwidth trial {trial}/{max_trials}: "
                          f"upload {blob_mb}MB in {up_elapsed:.2f}s "
                          f"({up_mbps:.1f} Mbps)")

                t1 = time.monotonic()
                data = drive_download_chunk(service, gdrive_id)
                down_elapsed = time.monotonic() - t1
                if data and down_elapsed > 0:
                    down_mbps = (blob_mb * 8) / down_elapsed
                    download_mbps_samples.append(down_mbps)
                    log.debug(f"[Calibration] Bandwidth trial {trial}/{max_trials}: "
                              f"download {blob_mb}MB in {down_elapsed:.2f}s "
                              f"({down_mbps:.1f} Mbps)")
            else:
                log.warning(f"[Calibration] Bandwidth trial {trial}/{max_trials}: "
                            f"upload did not return a gdrive_id — skipping "
                            f"this trial")
        except Exception as e:
            log.warning(f"[Calibration] Bandwidth trial {trial}/{max_trials} "
                        f"failed ({e}) — skipping this trial")
        finally:
            # Clean up the calibration blob so repeated process starts don't
            # litter the user's Drive folder — not stated in the guide, but
            # a calibration probe should not leave permanent artifacts.
            if gdrive_id:
                try:
                    drive_delete_file(service, gdrive_id)
                except Exception as e:
                    log.warning(f"[Calibration] Could not clean up "
                                f"calibration blob {gdrive_id}: {e}")

        if (trial >= min_trials
                and _confidence_met(upload_mbps_samples, cv_threshold)
                and _confidence_met(download_mbps_samples, cv_threshold)):
            log.debug(f"[Calibration] Bandwidth baseline: confidence reached "
                      f"after {trial} trial(s) (cv<={cv_threshold}) — "
                      f"stopping early")
            break

    if not upload_mbps_samples or not download_mbps_samples:
        log.warning("[Calibration] Bandwidth baseline: no successful trials — "
                    "caller will use a conservative fallback")
        return None, None, None, None

    up_median = statistics.median(upload_mbps_samples)
    down_median = statistics.median(download_mbps_samples)
    log.debug(f"[Calibration] Bandwidth baseline (median of "
              f"{len(upload_mbps_samples)} up / {len(download_mbps_samples)} "
              f"down trials): upload={up_median:.1f}Mbps "
              f"(min={min(upload_mbps_samples):.1f}) "
              f"download={down_median:.1f}Mbps "
              f"(min={min(download_mbps_samples):.1f})")
    return up_median, upload_mbps_samples, down_median, download_mbps_samples


def measure_bandwidth_probe(blob_kb: int) -> tuple:
    """6B.3 — scheduled keepalive probe, belt-and-suspenders.

    Reuses this module's own blob-transfer mechanism (guide 2.4,
    _sample_bandwidth_baseline above) rather than inventing a second
    Drive-transfer code path, but deliberately does ONE transfer, not a
    confidence-gated multi-trial run — this is a floor on staleness for
    the bandwidth Gate's live data, not a re-calibration. Intentionally
    tiny (`blob_kb`, default 64KB — see config.BANDWIDTH_PROBE_BLOB_KB)
    compared to calibration's own startup blob.

    Caller (throttle_monitor._fire_bandwidth_probe()) is responsible for
    feeding the result into report_chunk_result("bandwidth", ...) — this
    function stays state.py-agnostic so calibration.py (a lower layer)
    never has to import state.py (a higher layer); see state.py's own
    comment on this same layering rule at its calibration import site.

    Returns (ok: bool, latency_ms: float). ok=False (with latency_ms=0.0)
    on any failure to obtain a Drive service, upload, or download — the
    caller reports this as a failed sample, same as any other transient
    bandwidth failure, rather than silently skipping the tick.
    """
    from .drive_client import (
        get_drive_service, drive_upload_chunk, drive_download_chunk,
        drive_delete_file,
    )

    blob = os.urandom(max(1, blob_kb) * 1024)
    gdrive_id = None
    try:
        service = get_drive_service()
    except Exception as e:
        log.warning(f"[Calibration] Bandwidth probe: could not obtain "
                    f"Drive service ({e}) — reporting failed sample")
        return False, 0.0

    try:
        t0 = time.monotonic()
        chunk_name = f"_mpsas_bwprobe_{uuid.uuid4().hex}.bin"
        gdrive_id = drive_upload_chunk(service, blob, chunk_name)
        if not gdrive_id:
            log.warning("[Calibration] Bandwidth probe: upload did not "
                        "return a gdrive_id — reporting failed sample")
            return False, (time.monotonic() - t0) * 1000.0
        data = drive_download_chunk(service, gdrive_id)
        latency_ms = (time.monotonic() - t0) * 1000.0
        if not data:
            log.warning("[Calibration] Bandwidth probe: download returned "
                        "no data — reporting failed sample")
            return False, latency_ms
        log.debug(f"[Calibration] Bandwidth probe: {blob_kb}KB round trip "
                  f"in {latency_ms:.1f}ms")
        return True, latency_ms
    except Exception as e:
        log.warning(f"[Calibration] Bandwidth probe failed: {e} — "
                    f"reporting failed sample")
        return False, 0.0
    finally:
        if gdrive_id:
            try:
                drive_delete_file(service, gdrive_id)
            except Exception as e:
                log.warning(f"[Calibration] Could not clean up bandwidth "
                            f"probe blob {gdrive_id}: {e}")


def _sample_large_payload_baseline(min_trials: int = MIN_CALIBRATION_TRIALS,
                                    max_trials: int = MAX_CALIBRATION_TRIALS,
                                    cv_threshold: float = CALIBRATION_CV_THRESHOLD,
                                    blob_mb: int = None):
    """5C‑ii.2 — measure this device's real sustained large-payload
    transfer throughput at calibration time. Structurally identical to
    _sample_bandwidth_baseline() above (same Drive service, same
    confidence-based multi-trial loop, same cleanup-in-finally discipline)
    — reused rather than reinvented, per the 5C‑ii guide's explicit
    instruction not to invent a second calibration convention.

    The only real difference is the blob size: `blob_mb` defaults to
    config.LARGE_PAYLOAD_CALIBRATION_MB (several CHUNK_SIZE chunks back to
    back) instead of _calibration_blob_mb()'s single chunk, so this probe
    is shaped like a huge single payload rather than an ordinary small
    file — the same "measure at the size production code actually uses"
    reasoning 5A.3 applied to the small-file probe, applied here to the
    huge-payload one.

    Units: MB/s, not Mbps. throttle_monitor._rolling_window_stats()'s
    `mbps` — what a live BASELINE_MBPS_LARGE reading is compared against
    every tick — is actually MB/s (sum(bytes)/1MB/seconds) despite the
    variable name; matching that unit here, rather than reusing
    _sample_bandwidth_baseline()'s Mbps convention, avoids introducing
    exactly the kind of units mismatch 5B's root-cause fix exists to
    prevent.

    Returns (upload_mb_s_samples, download_mb_s_samples), each a list of
    floats — or ([], []) if Drive is unavailable this run. An empty
    result means "no fresh reading this run", not "device measured as
    unusably slow" — see derive_large_payload_baseline()'s own None
    handling below.
    """
    from .drive_client import (
        get_drive_service, drive_upload_chunk, drive_download_chunk,
        drive_delete_file,
    )

    if blob_mb is None:
        blob_mb = LARGE_PAYLOAD_CALIBRATION_MB
    upload_mb_s_samples = []
    download_mb_s_samples = []

    try:
        service = get_drive_service()
    except Exception as e:
        log.warning(f"[Calibration] Large-payload baseline: could not obtain "
                    f"Drive service ({e}) — skipping; caller treats this "
                    f"run's fresh-calibration reading as unavailable")
        return [], []

    blob = os.urandom(blob_mb * 1024 * 1024)

    for trial in range(1, max_trials + 1):
        chunk_name = f"_mpsas_calibration_large_{uuid.uuid4().hex}.bin"
        gdrive_id = None
        try:
            t0 = time.monotonic()
            gdrive_id = drive_upload_chunk(service, blob, chunk_name)
            up_elapsed = time.monotonic() - t0
            if gdrive_id and up_elapsed > 0:
                up_mb_s = blob_mb / up_elapsed
                upload_mb_s_samples.append(up_mb_s)
                log.debug(f"[Calibration] Large-payload trial {trial}/{max_trials}: "
                          f"upload {blob_mb}MB in {up_elapsed:.2f}s ({up_mb_s:.2f} MB/s)")

                t1 = time.monotonic()
                data = drive_download_chunk(service, gdrive_id)
                down_elapsed = time.monotonic() - t1
                if data and down_elapsed > 0:
                    down_mb_s = blob_mb / down_elapsed
                    download_mb_s_samples.append(down_mb_s)
                    log.debug(f"[Calibration] Large-payload trial {trial}/{max_trials}: "
                              f"download {blob_mb}MB in {down_elapsed:.2f}s ({down_mb_s:.2f} MB/s)")
            else:
                log.warning(f"[Calibration] Large-payload trial {trial}/{max_trials}: "
                            f"upload did not return a gdrive_id — skipping this trial")
        except Exception as e:
            log.warning(f"[Calibration] Large-payload trial {trial}/{max_trials} "
                        f"failed ({e}) — skipping this trial")
        finally:
            # Same "don't litter the user's Drive folder" discipline as
            # _sample_bandwidth_baseline().
            if gdrive_id:
                try:
                    drive_delete_file(service, gdrive_id)
                except Exception as e:
                    log.warning(f"[Calibration] Could not clean up large-payload "
                                f"calibration blob {gdrive_id}: {e}")

        if (trial >= min_trials
                and _confidence_met(upload_mb_s_samples, cv_threshold)
                and _confidence_met(download_mb_s_samples, cv_threshold)):
            log.debug(f"[Calibration] Large-payload baseline: confidence "
                      f"reached after {trial} trial(s) (cv<={cv_threshold}) — "
                      f"stopping early")
            break

    if not upload_mb_s_samples or not download_mb_s_samples:
        log.warning("[Calibration] Large-payload baseline: no successful "
                    "trials — caller treats this run's fresh-calibration "
                    "reading as unavailable (falls back to the rolling "
                    "baseline alone, if one exists)")

    return upload_mb_s_samples, download_mb_s_samples


def derive_large_payload_baseline(upload_samples, download_samples,
                                   gate_decrease_factor: float = DEFAULT_GATE_DECREASE_FACTOR):
    """5C‑ii.2 — turns raw _sample_large_payload_baseline() samples into
    the single per-device fresh-calibration number. Reuses derive_floor()
    (5A.2) rather than a new formula:

      1. Pick the bottleneck direction — the same "smaller of the two
         measured directions" logic compute_bandwidth_ceiling() already
         uses (BASELINE_MBPS_LARGE should protect whichever direction
         actually degrades first, not whichever direction happens to be
         faster).
      2. Take that direction's median as an informal ceiling, then derive
         a conservative floor from its real observed variance — exactly
         how bandwidth_floor/disk_floor are already derived in
         run_startup_calibration() below.

    Returns None if neither direction produced any samples (Drive was
    unavailable this run, or every trial failed). Callers MUST treat None
    as "no fresh reading this run", never as "0.0 MB/s" — collapsing to
    zero would make check_mbps_floor trip on literally every tick.
    """
    if not upload_samples and not download_samples:
        return None
    up_median = statistics.median(upload_samples) if upload_samples else float("inf")
    down_median = statistics.median(download_samples) if download_samples else float("inf")
    bottleneck_samples = upload_samples if up_median <= down_median else download_samples
    bottleneck_median = min(up_median, down_median)
    return derive_floor(bottleneck_samples, bottleneck_median, gate_decrease_factor)


def _sample_disk_baseline(test_mb: int = DISK_TEST_MB,
                           min_trials: int = MIN_CALIBRATION_TRIALS,
                           max_trials: int = MAX_CALIBRATION_TRIALS,
                           cv_threshold: float = CALIBRATION_CV_THRESHOLD):
    """guide 2.4 + Section 5A (5A.1, 5A.2): write + read a throwaway
    `test_mb` temp file in SERVER_DIR, measure achieved MB/s both
    directions.

    5A.1 root-cause fix: this previously ran a SINGLE trial — "disk_ceiling
    is worse [than bandwidth]: only ONE trial runs, so there is not even a
    median to fall back on." Brought up to the exact same confidence-based,
    multi-trial pattern _sample_bandwidth_baseline() already used, so
    disk_io now has real measured variance to derive a floor from too
    (5A.2), instead of disk_floor being set equal to disk_ceiling.

    Returns (write_median, write_samples, read_median). If every trial
    fails outright, returns (0.0, [], 0.0) — fails safe toward a collapsed
    ceiling (via compute_disk_ceiling's own max(0.0, ...)), never an
    optimistic default, matching this module's existing fail-safe
    convention for missing free-disk-space reads.
    """
    write_samples = []
    read_samples = []

    for trial in range(1, max_trials + 1):
        SERVER_DIR.mkdir(parents=True, exist_ok=True)
        tmp_path = SERVER_DIR / f"_mpsas_calibration_{uuid.uuid4().hex}.tmp"
        payload = os.urandom(test_mb * 1024 * 1024)
        try:
            t0 = time.monotonic()
            with open(tmp_path, "wb") as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            write_elapsed = time.monotonic() - t0
            if write_elapsed > 0:
                write_samples.append(test_mb / write_elapsed)

            t1 = time.monotonic()
            with open(tmp_path, "rb") as f:
                _ = f.read()
            read_elapsed = time.monotonic() - t1
            if read_elapsed > 0:
                read_samples.append(test_mb / read_elapsed)

            log.debug(f"[Calibration] Disk trial {trial}/{max_trials}: "
                      f"write {write_samples[-1] if write_samples else 0.0:.1f}MB/s, "
                      f"read {read_samples[-1] if read_samples else 0.0:.1f}MB/s")
        except Exception as e:
            log.warning(f"[Calibration] Disk trial {trial}/{max_trials} "
                        f"failed ({e}) — skipping this trial")
        finally:
            try:
                tmp_path.unlink(missing_ok=True)
            except Exception as e:
                log.warning(f"[Calibration] Could not remove calibration "
                            f"temp file {tmp_path}: {e}")

        if trial >= min_trials and _confidence_met(write_samples, cv_threshold):
            log.debug(f"[Calibration] Disk baseline: confidence reached "
                      f"after {trial} trial(s) (cv<={cv_threshold}) — "
                      f"stopping early")
            break

    if not write_samples:
        log.warning("[Calibration] Disk baseline: no successful trials — "
                    "write/read speeds default to 0.0 (fails safe toward a "
                    "collapsed ceiling, not an optimistic one)")
        return 0.0, [], 0.0

    write_median = statistics.median(write_samples)
    read_median = statistics.median(read_samples) if read_samples else 0.0
    log.debug(f"[Calibration] Disk baseline (median of {len(write_samples)} "
              f"trials): write={write_median:.1f}MB/s "
              f"(min={min(write_samples):.1f}) read={read_median:.1f}MB/s")
    return write_median, write_samples, read_median


def compute_admission_ceiling(ram_available_mb: float,
                               logical_cores: int = LOGICAL_CORES,
                               avg_worker_mb_footprint: float = AVG_WORKER_MB_FOOTPRINT_ESTIMATE,
                               headroom_reserve_pct: float = RAM_HEADROOM_RESERVE_PCT) -> float:
    """guide 2.3, Gate 0: min(LOGICAL_CORES*4, ram_available_mb /
    avg_worker_mb_footprint) — leave 15-20% RAM headroom; never compute
    against 100% free RAM."""
    usable_ram_mb = ram_available_mb * (1 - headroom_reserve_pct)
    ram_bound = usable_ram_mb / avg_worker_mb_footprint if avg_worker_mb_footprint > 0 else 0.0
    ceiling = min(logical_cores * 4, ram_bound)
    return max(0.0, ceiling)


def compute_bandwidth_ceiling(upload_mbps, download_mbps) -> float:
    """guide 2.3, Gate 1: measured link capacity from the calibration pass,
    not the NIC's rated speed. Uses the smaller of the two measured
    directions since Gate 1's job is to protect the achieved throughput in
    whichever direction is actually the bottleneck for this device."""
    values = [v for v in (upload_mbps, download_mbps) if v is not None]
    return min(values) if values else 0.0


def compute_disk_ceiling(write_mbps: float, free_disk_mb: float,
                          largest_expected_file_mb: float,
                          reserve_multiplier: int = DISK_RESERVE_MULTIPLIER) -> float:
    """guide 2.3, Gate 2: measured sustained write MB/s from calibration,
    capped so free disk space isn't exhausted mid-transfer (reserve >= 2x
    the largest expected file).

    NOTE on interpretation: the guide states the *intent* ("capped so free
    disk space isn't exhausted") without a formula. This implementation
    collapses the ceiling toward the floor if free disk space is already
    below the required reserve, and otherwise returns the measured write
    speed unchanged. Flagged for Section 4 review alongside the
    admission-ceiling worker-footprint estimate above — both are places
    this guide states a goal without a precise formula.
    """
    required_reserve_mb = reserve_multiplier * largest_expected_file_mb
    if free_disk_mb < required_reserve_mb:
        log.warning(f"[Calibration] Disk ceiling: free_disk_mb={free_disk_mb:.0f} "
                    f"is below the required reserve ({required_reserve_mb:.0f}MB, "
                    f"{reserve_multiplier}x largest expected file "
                    f"{largest_expected_file_mb:.0f}MB) — collapsing ceiling "
                    f"toward zero rather than risk a mid-transfer disk-full")
        return 0.0
    return max(0.0, write_mbps)


def run_startup_calibration(largest_expected_file_mb: float = DISK_TEST_MB * 4,
                             project: str = None) -> dict:
    """guide 2.4: the full startup calibration pass. Runs once (intended to
    be called once per process start, before any monitor loop begins —
    guide 2.4) and returns a dict with the three local Gate objects plus
    the raw measurements, logged at INFO per guide 2.4's "single most
    useful line for diagnosing a 'why is this device slow' report."

    Called automatically on every process start — see module docstring.

    PENDING: `largest_expected_file_mb` has no guide-specified default;
    DISK_TEST_MB * 4 (200MB) is a placeholder, and the one real call site
    (state.py:313) never overrides it, so this is always the 200MB guess
    in practice, never a real measured workload figure. A future caller
    should pass the real workload's actual largest expected file size
    once that's known.

    PENDING: `project` is optional, forwarded to _fleet_cooldown_active()
    (Section 3), but the one real call site (state.py:313) never supplies
    it — see _fleet_cooldown_active()'s docstring for why this stays
    opt-in rather than this function guessing a project on the caller's
    behalf.
    """
    import shutil

    t_start = time.monotonic()
    log.section("MultiGate startup calibration (Section 2)")

    taken_under_load = _fleet_cooldown_active(project)
    if taken_under_load:
        log.warning(f"[Calibration] Fleet-wide cooldown flag is active for "
                    f"project={project!r} — calibrating anyway (this device "
                    f"has no way to 'wait it out' mid-startup) but tagging "
                    f"this result taken_under_load=True. Per guide 2.4/"
                    f"Section 2 caution box, treat these numbers with "
                    f"suspicion.")

    cpu_pct, mem_pct, ram_available_mb = _sample_cpu_ram_baseline()
    upload_mbps, upload_samples, download_mbps, download_samples = _sample_bandwidth_baseline()
    write_mbps, write_samples, read_mbps = _sample_disk_baseline()

    try:
        free_disk_mb = shutil.disk_usage(SERVER_DIR).free / (1024 * 1024)
    except Exception as e:
        log.warning(f"[Calibration] Could not read free disk space for "
                    f"{SERVER_DIR}: {e} — assuming 0 (fails safe toward a "
                    f"collapsed disk ceiling, not an optimistic one)")
        free_disk_mb = 0.0

    # "Set each gate's floor = worst observed value during calibration
    # (start conservative)" (2.4), reconciled with "take the median... one
    # bad sample shouldn't skew the baseline" (2.4, bandwidth bullet): the
    # median-smoothed measurement IS the conservative *ceiling* here.
    # Section 5A: the floor is a DIFFERENT, deliberately lower number — see
    # derive_floor() below — never the ceiling reused a second time.
    admission_ceiling = compute_admission_ceiling(ram_available_mb)
    # Admission floor: conservative starting point derived from current
    # headroom, not a guess — never above the computed ceiling. Unaffected
    # by Section 5A (5A.2: "admission_floor already comes from a genuinely
    # different formula ... and is unaffected").
    admission_floor = min(admission_ceiling, max(1.0, LOGICAL_CORES))

    if upload_mbps is None or download_mbps is None:
        # Drive unreachable during calibration — fall back to a small,
        # explicitly conservative floor/ceiling rather than crashing
        # startup or silently assuming unlimited bandwidth. Flagged with a
        # WARNING so it's visible without verbose logging (guide 4.5 tone,
        # applied early since it's the same "system protecting itself"
        # category of event).
        log.warning("[Calibration] Bandwidth baseline unavailable — using "
                    "conservative fallback floor/ceiling (1.0 Mbps). This "
                    "device will climb from a low starting point once Gate "
                    "1 is actually wired in (Section 4); recalibrate once "
                    "Drive access is confirmed working.")
        bandwidth_floor = 1.0
        bandwidth_ceiling = 1.0
    else:
        bandwidth_ceiling = compute_bandwidth_ceiling(upload_mbps, download_mbps)
        # Section 5A root-cause fix: derive from real measured variance +
        # the invariant (floor <= ceiling*decrease_factor), never reuse
        # the ceiling. Use the samples from whichever direction is the
        # actual bottleneck (the smaller of the two medians) — the same
        # direction compute_bandwidth_ceiling() itself picked, so the
        # floor's variance basis matches the ceiling's basis.
        bottleneck_samples = (upload_samples if upload_mbps <= download_mbps
                               else download_samples)
        bandwidth_floor = derive_floor(bottleneck_samples, bandwidth_ceiling,
                                        DEFAULT_GATE_DECREASE_FACTOR)

    # Section 5C‑ii: fresh per-device large-payload baseline. Runs every
    # calibration pass — never carried over from a previous boot (5C‑ii.2)
    # — and is independent of the three Gate objects above; nothing here
    # is wired into any semaphore or lane-count sizing (that's 5C‑i).
    large_upload_samples, large_download_samples = _sample_large_payload_baseline()
    baseline_mbps_large = derive_large_payload_baseline(large_upload_samples,
                                                          large_download_samples)
    if baseline_mbps_large is None:
        log.warning("[Calibration] Large-payload baseline: no fresh reading "
                    "this run (Drive unavailable or every trial failed) — "
                    "throttle_monitor's rolling learned baseline, if any, "
                    "is the only signal available until the next calibration.")

    disk_ceiling = compute_disk_ceiling(write_mbps, free_disk_mb, largest_expected_file_mb)
    # Section 5A root-cause fix: derive_floor() naturally collapses to 0.0
    # here too when disk_ceiling is 0.0 (the free-disk-space fail-safe
    # above) — min(observed_min, 0.0*decrease_factor) is never > 0 — so no
    # separate "if disk_ceiling > 0" special case is needed anymore.
    disk_floor = derive_floor(write_samples, disk_ceiling,
                               DEFAULT_GATE_DECREASE_FACTOR)

    gates = {
        "admission": Gate("admission", floor=admission_floor,
                           safety_ceiling=admission_ceiling,
                           ewma_alpha=EWMA_ALPHA_P95),
        "bandwidth": Gate("bandwidth", floor=bandwidth_floor,
                           safety_ceiling=bandwidth_ceiling,
                           ewma_alpha=EWMA_ALPHA_P95),
        "disk_io":   Gate("disk_io", floor=disk_floor,
                           safety_ceiling=disk_ceiling,
                           ewma_alpha=EWMA_ALPHA_P95),
    }

    # ── Section 5B‑ii.2.4 — cold-start bootstrap ────────────────────────
    # Seed bandwidth/disk_io's live bdp_lanes() input (p95_latency_seconds)
    # from THIS calibration pass's own trials, reusing the samples already
    # gathered above rather than a fourth kind of probe. admission is
    # excluded — same reason it's excluded from rate->lane conversion
    # everywhere else (5B.5/5F caution #108: its evaluate() output is
    # already a lane count, not a rate, so bdp_lanes() never applies to it
    # and it has no p95-seconds concept to bootstrap).
    if upload_mbps is not None and download_mbps is not None:
        bandwidth_bootstrap_samples = (upload_samples if upload_mbps <= download_mbps
                                        else download_samples)
        bandwidth_bootstrap_p95 = derive_bootstrap_p95_seconds(
            bandwidth_bootstrap_samples, _calibration_blob_mb(), RATE_UNIT_MBPS)
        gates["bandwidth"].seed_bootstrap(p95_latency_seconds=bandwidth_bootstrap_p95)
    disk_bootstrap_p95 = derive_bootstrap_p95_seconds(
        write_samples, DISK_TEST_MB, RATE_UNIT_MB_PER_SEC)
    gates["disk_io"].seed_bootstrap(p95_latency_seconds=disk_bootstrap_p95)

    raw = {
        "cpu_pct": cpu_pct, "mem_pct": mem_pct,
        "ram_available_mb": ram_available_mb,
        "upload_mbps": upload_mbps, "download_mbps": download_mbps,
        "write_mbps": write_mbps, "read_mbps": read_mbps,
        "free_disk_mb": free_disk_mb,
        "taken_under_load": taken_under_load,
        # Section 5A additions — kept for diagnostics and for 5F's re-run
        # comparison (5A.4: floors moving should not, on their own, change
        # steady-state throughput on healthy hardware). Trial counts below
        # reflect the confidence-based protocol (min/max_calibration_trials);
        # a device that needed more trials than MIN_CALIBRATION_TRIALS had a
        # noisier link/disk than a device that stopped early.
        "bandwidth_upload_trials": len(upload_samples) if upload_samples else 0,
        "bandwidth_download_trials": len(download_samples) if download_samples else 0,
        "disk_write_trials": len(write_samples) if write_samples else 0,
        "calibration_blob_mb": _calibration_blob_mb(),
        # Section 5C‑ii additions — diagnostics for the fresh large-payload
        # reading, same "kept for diagnostics and 5F's re-run comparison"
        # rationale as the trial-count fields above.
        "large_payload_upload_trials": len(large_upload_samples),
        "large_payload_download_trials": len(large_download_samples),
        "large_payload_calibration_mb": LARGE_PAYLOAD_CALIBRATION_MB,
        "baseline_mbps_large": baseline_mbps_large,
        # Section 5B‑ii — the cold-start bootstrap seeds themselves,
        # kept for diagnostics (same rationale as the trial-count fields
        # above): a future "why didn't this device climb past 1 lane
        # right after startup" report should be answerable from this one
        # log line without re-instrumenting.
        "bandwidth_bootstrap_p95_seconds": gates["bandwidth"].bootstrap_p95_latency_seconds,
        "disk_io_bootstrap_p95_seconds": gates["disk_io"].bootstrap_p95_latency_seconds,
    }

    elapsed = time.monotonic() - t_start
    log.info(f"[Calibration] DONE in {elapsed:.2f}s "
             f"(taken_under_load={taken_under_load}) — "
             f"admission: floor={admission_floor:.2f} ceiling={admission_ceiling:.2f} | "
             f"bandwidth: floor={bandwidth_floor:.2f}Mbps ceiling={bandwidth_ceiling:.2f}Mbps "
             f"bootstrap_p95={raw['bandwidth_bootstrap_p95_seconds']!r}s | "
             f"disk_io: floor={disk_floor:.2f}MB/s ceiling={disk_ceiling:.2f}MB/s "
             f"bootstrap_p95={raw['disk_io_bootstrap_p95_seconds']!r}s | "
             f"baseline_mbps_large="
             f"{'n/a' if baseline_mbps_large is None else f'{baseline_mbps_large:.2f}MB/s'} | "
             f"raw={raw}")

    # Section 5C‑ii: baseline_mbps_large surfaced as its own top-level key
    # (not buried in `raw`, not folded into `gates`) because it isn't a
    # Gate object — 5C‑i is what turns it into one (LARGE_PAYLOAD_SEMAPHORE's
    # sizing input). state.initialize_local_gates() reads this key
    # specifically to populate state.LOCAL_BASELINE_MBPS_LARGE.
    return {"gates": gates, "raw": raw, "taken_under_load": taken_under_load,
            "baseline_mbps_large": baseline_mbps_large}
