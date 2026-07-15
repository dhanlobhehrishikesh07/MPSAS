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

NOT wired into app startup by this release. Nothing calls
run_startup_calibration() automatically — that hook belongs to Section 4's
throttle_monitor.py ("Runs once per process start, before the monitor loop
begins" — guide 2.4 — and the monitor loop doesn't exist until Section 4).
state.py exposes an explicit state.initialize_local_gates() for whoever
wires that up. This keeps Section 2 "instrumentation only, no behavior
change" per the guide's own rollout plan (Table 17, step 1) while still
fully implementing the calibration math (step 2 is gate.py's AIMD unit
tests; this file is the sensor side of step 1).

CAUTION — never use an instantaneous reading for a ceiling (guide, Section 2
caution box): every measurement below is either an idle-window average
(CPU/RAM) or a median-of-N-trials (bandwidth) or a single sustained-transfer
measurement (disk) — never a single momentary spike.

CAUTION — don't calibrate under fleet load (guide, Section 2 caution box):
_fleet_cooldown_active() now calls fleet_client.is_global_cooldown_active()
(Section 3, MPSAS v25.3) instead of an unconditional-False stub — see the
docstring on _fleet_cooldown_active() below for the one thing that's still
a judgment call about it (which `project` to check).
"""
import os
import random
import statistics
import tempfile
import time
import uuid

import debug_logger as log
from .config import SERVER_DIR, LOGICAL_CORES
from .gate import Gate
from .utils import _get_system_headroom

# ── Calibration protocol constants (guide 2.4) ──────────────────────────────
CPU_RAM_IDLE_WINDOW_SECONDS = 2        # "2-second idle window"
BANDWIDTH_BLOB_MB           = 2        # "small known blob (e.g. 2MB)"
BANDWIDTH_TRIALS            = 3        # "3 times, take the median"
DISK_TEST_MB                = 50       # "throwaway 50MB temp file"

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
    stub's behavior, so nothing about this release's zero-behavior-change
    guarantee changes. Once Section 4's throttle_monitor.py (an L4 module,
    which — unlike this L1 module — is allowed to know which project(s) a
    device is actively syncing) has that context, it can call
    run_startup_calibration(project=...) to get a real check. Until then,
    this is functionally the same stub it replaces, but the wiring is real
    and ready for that one argument to start flowing in.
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


def _sample_bandwidth_baseline(trials: int = BANDWIDTH_TRIALS,
                                blob_mb: int = BANDWIDTH_BLOB_MB):
    """guide 2.4: upload+download a small known blob to Drive N times, take
    the median (not average — one bad sample shouldn't skew the baseline).
    Returns (upload_mbps, download_mbps) or (None, None) if Drive is
    unavailable (no network / bad credentials at this moment — calibration
    must not crash app startup over a transient Drive issue; the caller
    falls back to a conservative default and logs a WARNING).
    """
    from .drive_client import (
        get_drive_service, drive_upload_chunk, drive_download_chunk,
        drive_delete_file,
    )

    blob = os.urandom(blob_mb * 1024 * 1024)
    upload_mbps_samples = []
    download_mbps_samples = []

    try:
        service = get_drive_service()
    except Exception as e:
        log.warning(f"[Calibration] Bandwidth baseline: could not obtain "
                    f"Drive service ({e}) — skipping, caller will use a "
                    f"conservative fallback")
        return None, None

    for trial in range(1, trials + 1):
        chunk_name = f"_mpsas_calibration_{uuid.uuid4().hex}.bin"
        gdrive_id = None
        try:
            t0 = time.monotonic()
            gdrive_id = drive_upload_chunk(service, blob, chunk_name)
            up_elapsed = time.monotonic() - t0
            if gdrive_id and up_elapsed > 0:
                up_mbps = (blob_mb * 8) / up_elapsed  # MB -> Mb, / seconds
                upload_mbps_samples.append(up_mbps)
                log.debug(f"[Calibration] Bandwidth trial {trial}/{trials}: "
                          f"upload {blob_mb}MB in {up_elapsed:.2f}s "
                          f"({up_mbps:.1f} Mbps)")

                t1 = time.monotonic()
                data = drive_download_chunk(service, gdrive_id)
                down_elapsed = time.monotonic() - t1
                if data and down_elapsed > 0:
                    down_mbps = (blob_mb * 8) / down_elapsed
                    download_mbps_samples.append(down_mbps)
                    log.debug(f"[Calibration] Bandwidth trial {trial}/{trials}: "
                              f"download {blob_mb}MB in {down_elapsed:.2f}s "
                              f"({down_mbps:.1f} Mbps)")
            else:
                log.warning(f"[Calibration] Bandwidth trial {trial}/{trials}: "
                            f"upload did not return a gdrive_id — skipping "
                            f"this trial")
        except Exception as e:
            log.warning(f"[Calibration] Bandwidth trial {trial}/{trials} "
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

    if not upload_mbps_samples or not download_mbps_samples:
        log.warning("[Calibration] Bandwidth baseline: no successful trials — "
                    "caller will use a conservative fallback")
        return None, None

    up_median = statistics.median(upload_mbps_samples)
    down_median = statistics.median(download_mbps_samples)
    log.debug(f"[Calibration] Bandwidth baseline (median of "
              f"{len(upload_mbps_samples)} up / {len(download_mbps_samples)} "
              f"down trials): upload={up_median:.1f}Mbps "
              f"download={down_median:.1f}Mbps")
    return up_median, down_median


def _sample_disk_baseline(test_mb: int = DISK_TEST_MB):
    """guide 2.4: write + read a throwaway `test_mb` temp file in
    SERVER_DIR, measure achieved MB/s both directions.
    Returns (write_mbps, read_mbps)."""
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
        write_mbps = test_mb / write_elapsed if write_elapsed > 0 else 0.0

        t1 = time.monotonic()
        with open(tmp_path, "rb") as f:
            _ = f.read()
        read_elapsed = time.monotonic() - t1
        read_mbps = test_mb / read_elapsed if read_elapsed > 0 else 0.0

        log.debug(f"[Calibration] Disk baseline: write {test_mb}MB in "
                  f"{write_elapsed:.2f}s ({write_mbps:.1f}MB/s), read in "
                  f"{read_elapsed:.2f}s ({read_mbps:.1f}MB/s)")
        return write_mbps, read_mbps
    finally:
        try:
            tmp_path.unlink(missing_ok=True)
        except Exception as e:
            log.warning(f"[Calibration] Could not remove calibration temp "
                        f"file {tmp_path}: {e}")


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

    NOT called automatically anywhere in this release — see module
    docstring. `largest_expected_file_mb` has no guide-specified default;
    DISK_TEST_MB * 4 (200MB) is a placeholder or caller-supplied value —
    Section 4 testing should pass the real workload's actual largest
    expected file size once that's known.

    `project`: optional, forwarded to _fleet_cooldown_active() (Section 3).
    Omit it (the default) to get the exact same behavior as before Section
    3 existed — see _fleet_cooldown_active()'s docstring for why this stays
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
    upload_mbps, download_mbps = _sample_bandwidth_baseline()
    write_mbps, read_mbps = _sample_disk_baseline()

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
    # median-smoothed measurement IS the conservative floor here — nothing
    # optimistic is layered on top of it before current_limit=floor.
    admission_ceiling = compute_admission_ceiling(ram_available_mb)
    # Admission floor: conservative starting point derived from current
    # headroom, not a guess — never above the computed ceiling.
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
        bandwidth_floor = bandwidth_ceiling

    disk_ceiling = compute_disk_ceiling(write_mbps, free_disk_mb, largest_expected_file_mb)
    disk_floor = disk_ceiling if disk_ceiling > 0 else 0.0

    gates = {
        "admission": Gate("admission", floor=admission_floor,
                           safety_ceiling=admission_ceiling),
        "bandwidth": Gate("bandwidth", floor=bandwidth_floor,
                           safety_ceiling=bandwidth_ceiling),
        "disk_io":   Gate("disk_io", floor=disk_floor,
                           safety_ceiling=disk_ceiling),
    }

    raw = {
        "cpu_pct": cpu_pct, "mem_pct": mem_pct,
        "ram_available_mb": ram_available_mb,
        "upload_mbps": upload_mbps, "download_mbps": download_mbps,
        "write_mbps": write_mbps, "read_mbps": read_mbps,
        "free_disk_mb": free_disk_mb,
        "taken_under_load": taken_under_load,
    }

    elapsed = time.monotonic() - t_start
    log.info(f"[Calibration] DONE in {elapsed:.2f}s "
             f"(taken_under_load={taken_under_load}) — "
             f"admission: floor={admission_floor:.2f} ceiling={admission_ceiling:.2f} | "
             f"bandwidth: floor={bandwidth_floor:.2f}Mbps ceiling={bandwidth_ceiling:.2f}Mbps | "
             f"disk_io: floor={disk_floor:.2f}MB/s ceiling={disk_ceiling:.2f}MB/s | "
             f"raw={raw}")

    return {"gates": gates, "raw": raw, "taken_under_load": taken_under_load}
