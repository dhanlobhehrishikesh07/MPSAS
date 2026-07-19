"""
sync_engine.readiness
────────────────────────
Layer L2 — Sender-side proof-based readiness gate.

Companion: MPSAS_Concurrency_Fix_Developer_Guide.docx, Section 2.2
("Sender Side — Proof-Based Readiness Gate"), v25.7E.

ROOT CAUSE THIS CLOSES (guide Section 1): the sender's chunk-read workers
opened the source file for reading the instant watchdog's Created event
fired — before the external writing process had released its file handle.
On Windows this produces a sharing violation on every concurrent
chunk-read attempt simultaneously, so an entire huge payload fails in the
same instant (0/103 chunks, Section 7 / Test #2). This module is the
layered, proof-first gate inserted between duplicate-detection and
dispatch in watcher.py's _trigger_sync (Implementation Map, Section 3).

DESIGN — this gate is thin and dispatch-time-only:
  * Small files (< 4 chunks, config.is_huge_payload()): a single fast
    exclusive-open probe, no polling loop — preserves burst throughput.
  * Huge files (>= 4 chunks): Layer 2a (size/mtime stability pre-filter,
    capped) -> Layer 2b (exclusive-open proof probe on Windows;
    stability-only signal on POSIX, where mandatory locks aren't
    guaranteed) -> dispatch.
  * This function ALWAYS returns and lets dispatch proceed — it is a
    best-effort proof gate, not a hard blocker. The real safety net for
    anything that slips past it is Layer 2c: sync_ops.py's per-chunk read
    retry with backoff (see that module).

CAUTION (guide Section 5 / Section 7 "Notes for Future Developers"):
  - Do not apply the huge-file stability-polling loop to every file —
    that would visibly regress small-file burst throughput. The
    size-conditional branch via config.is_huge_payload() is not optional.
  - Do not port the Windows exclusive-open probe to POSIX and assume an
    equivalent guarantee — POSIX mandatory locks are not enforced by
    default, so a clean open() there is not real proof of readiness.
  - This is a dispatch-time check, O(1) per file. Do not move any part of
    it inside a per-chunk loop — that reintroduces a per-chunk cost that
    scales badly on huge files.
"""
import sys
import time
from pathlib import Path

import debug_logger as log
from .config import (
    CHUNK_SIZE, is_huge_payload,
    READINESS_STABILITY_POLL_SECONDS, READINESS_STABILITY_MAX_CHECKS,
    READINESS_PROBE_RETRY_ATTEMPTS, READINESS_PROBE_RETRY_DELAY_SECONDS,
    READINESS_GATE_MAX_SECONDS,
)

_IS_WINDOWS = sys.platform.startswith("win")


def _estimate_total_chunks(path: Path) -> int:
    """Same chunk-count arithmetic sync_ops.sync_create_file uses
    (max(1, ceil(size / CHUNK_SIZE))) — this gate runs BEFORE that
    function, so it needs its own cheap estimate from a single stat()
    call rather than waiting for the real total_chunks to be computed
    downstream. Any error resolving size is treated as "not huge" (a
    missing/inaccessible file gets the fast small-file path — sync_ops
    will fail its own not-found check moments later regardless).
    """
    try:
        size = path.stat().st_size
    except OSError:
        return 1
    return max(1, (size + CHUNK_SIZE - 1) // CHUNK_SIZE)


def _exclusive_open_probe(path: Path) -> bool:
    """Layer 2b's actual proof primitive. A plain open()+close() is
    meaningful proof specifically because it is the SAME operation that
    was failing accidentally, N times, inside the chunk-read workers
    (guide Problem Statement) — triggering it once, deliberately, at
    dispatch time is a real test of the exact condition that mattered,
    not a proxy for it. On Windows, an external writer still holding its
    handle with default (non-shared) access makes this raise immediately;
    a clean return is real proof the handle has been released.
    """
    try:
        with open(path, "rb"):
            pass
        return True
    except (PermissionError, OSError) as e:
        log.debug(f"[Readiness] exclusive-open probe failed for {path.name}: {e}")
        return False


def _wait_for_stability(path: Path, max_checks: int, poll_seconds: float) -> bool:
    """Layer 2a. A file is 'stable' once two consecutive polls, one
    poll_seconds apart, observe an unchanged (size, mtime) pair. Bounded
    at max_checks polls so a genuinely slow external writer cannot stall
    dispatch indefinitely — this is a pre-filter, not a hard gate.
    """
    try:
        prev = path.stat()
    except OSError:
        return False
    for _ in range(max_checks):
        time.sleep(poll_seconds)
        try:
            cur = path.stat()
        except OSError:
            return False
        if cur.st_size == prev.st_size and cur.st_mtime == prev.st_mtime:
            return True
        prev = cur
    return False


def gate_before_dispatch(path: Path) -> None:
    """Called once per file, from watcher.py's _trigger_sync — after the
    existing duplicate-tracking checks, before _mark_sender_uploading()
    (Implementation Map, Section 3). Never raises: any internal error just
    returns early so a bug in this gate can never block an upload it
    isn't responsible for gating.
    """
    start = time.monotonic()
    try:
        total_chunks = _estimate_total_chunks(path)
    except Exception as e:
        log.debug(f"[Readiness] gate skipped for {path} (estimate failed: {e})")
        return

    if not is_huge_payload(total_chunks):
        # Small files: single fast exclusive-open probe, no polling loop.
        ok = _exclusive_open_probe(path)
        log.debug(f"[Readiness] small-file probe for {path.name}: "
                  f"ready={ok} (~{total_chunks} chunk(s))")
        return

    log.debug(f"[Readiness] huge-file gate starting for {path.name} "
              f"(~{total_chunks} chunks)")

    # Layer 2a — size/mtime stability pre-filter, capped.
    stable = _wait_for_stability(path, READINESS_STABILITY_MAX_CHECKS,
                                  READINESS_STABILITY_POLL_SECONDS)
    elapsed = time.monotonic() - start
    if elapsed > READINESS_GATE_MAX_SECONDS:
        log.warning(f"[Readiness] gate ceiling ({READINESS_GATE_MAX_SECONDS}s) hit for "
                    f"{path.name} after stability check (stable={stable}) — "
                    f"dispatching anyway; Layer 2c per-chunk retry is the real "
                    f"safety net.")
        return

    # Layer 2b — exclusive-open proof probe (Windows) / stability-only
    # signal (POSIX).
    if _IS_WINDOWS:
        proven = False
        for attempt in range(1, READINESS_PROBE_RETRY_ATTEMPTS + 1):
            if time.monotonic() - start > READINESS_GATE_MAX_SECONDS:
                break
            if _exclusive_open_probe(path):
                proven = True
                break
            time.sleep(READINESS_PROBE_RETRY_DELAY_SECONDS)
        if proven:
            log.debug(f"[Readiness] Windows exclusive-open proof obtained for "
                      f"{path.name} after {time.monotonic() - start:.2f}s")
        else:
            log.warning(f"[Readiness] Windows exclusive-open proof NOT obtained for "
                        f"{path.name} within the gate budget — dispatching anyway; "
                        f"Layer 2c per-chunk retry is the real safety net.")
    else:
        # POSIX: mandatory locks aren't enforced by default, so a clean
        # open() here would not be real proof of readiness (guide caution
        # "Windows/POSIX are not interchangeable here"). Layer 2a's
        # stability signal is the best available readiness signal here.
        log.debug(f"[Readiness] POSIX platform — leaning on Layer 2a stability "
                  f"signal (stable={stable}) for {path.name}")

    log.debug(f"[Readiness] gate complete for {path.name} in "
              f"{time.monotonic() - start:.2f}s — dispatching")
