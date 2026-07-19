"""
tests/test_apply_ops_section6c.py
──────────────────────────────────
Unit tests for Section 6C — Bounded Retry / Circuit Breaker for Download
Workers.

Covers the 6 tests required by MPSAS_Section6_Split_Developer_Guide.docx
before 6C ships:
    1. Bounded retry count
    2. Fast-path on missing parent directory
    3. Exponential backoff shape
    4. Single failure report per chunk
    5. Transient race still recovers
    6. Reference-hardware regression, end to end

Tests 1-5 drive sync_engine.apply_ops._write_chunk_with_backoff directly —
the exact function 6C introduces — with time.sleep monkeypatched to a
recording no-op so the suite runs in milliseconds instead of really
waiting out the backoff schedule. Test 6 drives the real
_download_file_chunks pipeline end to end (same "simulation harness
proves the logic; real hardware proves the wire" split used by
test_throttle_monitor_section6b.py) with Drive calls monkeypatched out,
and does NOT mock time.sleep — it asserts on real wall-clock elapsed
time, because the whole point of 6C is that this is now fast for real.

Standalone script (no pytest dependency) — run with:
    python tests/test_apply_ops_section6c.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import builtins
import hashlib
import os
import shutil
import sys
import tempfile
import threading
import time
import uuid as uuid_mod
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import Gate  # noqa: E402
from sync_engine import state, apply_ops  # noqa: E402
from sync_engine.config import (  # noqa: E402
    MAX_CHUNK_RETRY_ATTEMPTS, CHUNK_RETRY_BASE_DELAY_SECONDS,
    CHUNK_RETRY_MAX_DELAY_SECONDS,
)


def _fresh_gates():
    """Real Gate objects, installed into state.LOCAL_GATES so
    report_chunk_result() (state.py) actually records into them — exactly
    the object _write_chunk_with_backoff reports into via the
    module-level report_chunk_result import."""
    gates = {
        "bandwidth": Gate("bandwidth", floor=1.0, safety_ceiling=64.0, window_size=20),
        "disk_io":   Gate("disk_io", floor=1.0, safety_ceiling=64.0, window_size=20),
        "admission": Gate("admission", floor=4.0, safety_ceiling=32.0, window_size=20),
    }
    state.LOCAL_GATES.clear()
    state.LOCAL_GATES.update(gates)
    return gates


class _NoSleep:
    """Records every time.sleep() call this test lets happen instead of
    actually sleeping, so backoff-shape assertions run instantly."""

    def __init__(self):
        self.delays = []

    def __call__(self, seconds):
        self.delays.append(seconds)


def test_bounded_retry_count():
    """1. A chunk whose target never appears makes exactly
    MAX_CHUNK_RETRY_ATTEMPTS attempts, then stops — never a 6th call."""
    gates = _fresh_gates()
    tmpdir = tempfile.mkdtemp()
    try:
        # Parent dir exists, but the file itself never does — every
        # open(local_path, "r+b") raises FileNotFoundError, forcing the
        # exhausted-attempts path rather than the isdir() fast path.
        local_path = Path(tmpdir) / "never_appears.bin"

        open_calls = {"count": 0}
        real_open = builtins.open

        def _counting_open(path, mode, *a, **kw):
            if str(path) == str(local_path):
                open_calls["count"] += 1
            return real_open(path, mode, *a, **kw)

        apply_ops.open = _counting_open
        no_sleep = _NoSleep()
        real_sleep = apply_ops.time.sleep
        apply_ops.time.sleep = no_sleep
        try:
            result = apply_ops._write_chunk_with_backoff(
                local_path, b"data", 0, str(uuid_mod.uuid4()))
        finally:
            del apply_ops.open
            apply_ops.time.sleep = real_sleep

        assert result is False, "a permanently-missing target must report failure, not raise"
        assert open_calls["count"] == MAX_CHUNK_RETRY_ATTEMPTS, (
            f"expected exactly {MAX_CHUNK_RETRY_ATTEMPTS} attempts, "
            f"got {open_calls['count']} — the pre-6C bug had no bound at all")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_fast_path_on_missing_parent_directory():
    """2. Deleting the parent directory before the first attempt results
    in exactly 1 attempt and an immediate abandon, not a full retry
    budget."""
    gates = _fresh_gates()
    tmpdir = tempfile.mkdtemp()
    local_path = Path(tmpdir) / "orphaned.bin"
    shutil.rmtree(tmpdir, ignore_errors=True)  # parent dir confirmed gone
    assert not os.path.isdir(os.path.dirname(local_path))

    no_sleep = _NoSleep()
    real_sleep = apply_ops.time.sleep
    apply_ops.time.sleep = no_sleep
    try:
        result = apply_ops._write_chunk_with_backoff(
            local_path, b"data", 0, str(uuid_mod.uuid4()))
    finally:
        apply_ops.time.sleep = real_sleep

    assert result is False
    assert no_sleep.delays == [], (
        f"a confirmed-permanently-gone parent directory must exit on the "
        f"very first check with zero sleeps — got delays={no_sleep.delays}. "
        f"This is what collapses the 7-minute reference-hardware loop down "
        f"to a single log line.")


def test_exponential_backoff_shape():
    """3. Recorded delays between attempts match base*2^(n-1) capped at
    CHUNK_RETRY_MAX_DELAY_SECONDS, in order."""
    gates = _fresh_gates()
    tmpdir = tempfile.mkdtemp()
    try:
        local_path = Path(tmpdir) / "never_appears.bin"
        no_sleep = _NoSleep()
        real_sleep = apply_ops.time.sleep
        apply_ops.time.sleep = no_sleep
        try:
            apply_ops._write_chunk_with_backoff(
                local_path, b"data", 0, str(uuid_mod.uuid4()))
        finally:
            apply_ops.time.sleep = real_sleep

        expected = [
            min(CHUNK_RETRY_MAX_DELAY_SECONDS,
                CHUNK_RETRY_BASE_DELAY_SECONDS * (2 ** (attempt - 1)))
            for attempt in range(1, MAX_CHUNK_RETRY_ATTEMPTS)  # no delay after the final attempt
        ]
        assert no_sleep.delays == expected, (
            f"backoff schedule mismatch: got {no_sleep.delays}, "
            f"expected {expected} (base={CHUNK_RETRY_BASE_DELAY_SECONDS}, "
            f"cap={CHUNK_RETRY_MAX_DELAY_SECONDS})")
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_single_failure_report_per_chunk():
    """4. report_chunk_result("disk_io", False, ...) is called exactly
    once for an abandoned chunk, regardless of attempt count."""
    gates = _fresh_gates()
    tmpdir = tempfile.mkdtemp()
    try:
        local_path = Path(tmpdir) / "never_appears.bin"
        no_sleep = _NoSleep()
        real_sleep = apply_ops.time.sleep
        apply_ops.time.sleep = no_sleep
        disk_io_before = gates["disk_io"].samples_seen
        try:
            apply_ops._write_chunk_with_backoff(
                local_path, b"data", 0, str(uuid_mod.uuid4()))
        finally:
            apply_ops.time.sleep = real_sleep

        reports_filed = gates["disk_io"].samples_seen - disk_io_before
        assert reports_filed == 1, (
            f"expected exactly 1 disk_io report for the abandoned chunk "
            f"(regardless of {MAX_CHUNK_RETRY_ATTEMPTS} attempts), got "
            f"{reports_filed} — a retry storm reporting once per attempt "
            f"was the independent bug that polluted disk_io's own p95 "
            f"during the concurrent large-payload test")
        assert gates["disk_io"].window[-1] == (False, 0.0)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_transient_race_still_recovers():
    """5. A target that appears on attempt 2 of 5 succeeds normally and
    reports exactly one True result."""
    gates = _fresh_gates()
    tmpdir = tempfile.mkdtemp()
    try:
        local_path = Path(tmpdir) / "arrives_late.bin"
        chunk_bytes = b"x" * 32
        real_open = builtins.open
        attempt_count = {"n": 0}

        def _flaky_open(path, mode, *a, **kw):
            if str(path) == str(local_path):
                attempt_count["n"] += 1
                if attempt_count["n"] == 1:
                    # First attempt: target genuinely not there yet — a
                    # real, transient FileNotFoundError, not a permanent
                    # one. Parent dir stays present the whole time.
                    raise FileNotFoundError(str(local_path))
                if attempt_count["n"] == 2:
                    # Second attempt: file "appears" — create it for real
                    # and let the retry proceed to a genuine write.
                    real_open(path, "wb").close()
            return real_open(path, mode, *a, **kw)

        apply_ops.open = _flaky_open
        no_sleep = _NoSleep()
        real_sleep = apply_ops.time.sleep
        apply_ops.time.sleep = no_sleep
        disk_io_before = gates["disk_io"].samples_seen
        try:
            # CHUNK_SIZE-sized seek target must exist for f.seek()+f.write()
            # to succeed once the file is created above — pre-truncate to
            # a safe size via os.ftruncate is unnecessary here since we
            # seek to offset 0 (chunk_index=0).
            result = apply_ops._write_chunk_with_backoff(
                local_path, chunk_bytes, 0, str(uuid_mod.uuid4()))
        finally:
            del apply_ops.open
            apply_ops.time.sleep = real_sleep

        assert result is True, "a target that appears mid-retry must be treated as a normal success"
        assert attempt_count["n"] == 2, f"expected recovery on attempt 2, took {attempt_count['n']}"
        reports_filed = gates["disk_io"].samples_seen - disk_io_before
        assert reports_filed == 1, f"expected exactly one True report, got {reports_filed} total reports"
        assert gates["disk_io"].window[-1][0] is True
        assert local_path.read_bytes() == chunk_bytes
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_reference_hardware_regression_end_to_end():
    """6. Re-running the exact delete-mid-transfer scenario that produced
    7+ minutes of retries on burst_000070.bin now shows the chunk
    abandoned within CHUNK_RETRY_MAX_DELAY_SECONDS-scale time, not
    minutes. Drives the real _download_file_chunks pipeline; does NOT
    mock time.sleep, so this is a genuine wall-clock assertion."""
    gates = _fresh_gates()
    project = "TestProject"
    file_uuid = str(uuid_mod.uuid4())
    total_chunks = 2
    chunk_size = 1024
    apply_ops.CHUNK_SIZE = chunk_size

    chunk_bytes = [bytes([i]) * chunk_size for i in range(total_chunks)]
    chunk_hashes = [hashlib.sha256(b).hexdigest() for b in chunk_bytes]
    full_content = b"".join(chunk_bytes)
    expected_hash = hashlib.sha256(full_content).hexdigest()

    tmpdir = tempfile.mkdtemp()
    local_path = Path(tmpdir) / "burst_000070.bin"
    # [v25.7E] Pre-sized ghost shell lives under the staging name.
    staging_path = Path(str(local_path) + apply_ops.STAGING_FILE_SUFFIX)
    staging_path.write_bytes(b"\x00" * len(full_content))

    state.PROJECT_SYNC_STATE[project] = {
        "transfer": {
            file_uuid: {
                "chunks": {
                    str(i): {"status": "READY", "gdrive_id": f"g{i}", "hash": chunk_hashes[i]}
                    for i in range(total_chunks)
                }
            }
        }
    }

    deleted_after_first_chunk = {"done": False}

    def _fake_download_chunk(service, gid):
        idx = int(gid[1:])
        if idx == 1 and not deleted_after_first_chunk["done"]:
            # Mirrors "deleting the destination folder mid-transfer" —
            # the first chunk lands fine, then the destination vanishes
            # out from under the second chunk's write.
            shutil.rmtree(tmpdir, ignore_errors=True)
            deleted_after_first_chunk["done"] = True
        return chunk_bytes[idx]

    apply_ops.get_drive_service = lambda: "fake-drive-service"
    apply_ops.drive_download_chunk = _fake_download_chunk
    apply_ops.mark_transfer_server_done = lambda project, file_uuid, server: None

    # _download_file_chunks only returns once downloaded_count == total_chunks
    # or its own separate MAX_DOWNLOAD_WAIT (20 min) file-level timeout fires
    # — chunk 1 here is permanently abandoned by design, so the function
    # legitimately won't return on its own within this test's budget. Run it
    # on a daemon thread and poll gate state instead, exactly like the
    # reference-hardware fix is actually evaluated: not "did the whole
    # 20-minute file-level wait end quickly" but "did THIS CHUNK get
    # abandoned quickly, exactly once, instead of retrying for 7+ minutes."
    t0 = time.monotonic()
    worker_thread = threading.Thread(
        target=apply_ops._download_file_chunks,
        args=(project, file_uuid, staging_path, local_path, total_chunks,
              expected_hash, "gsid-test"),
        daemon=True,
    )
    worker_thread.start()

    # Generous bound: comfortably above the worst-case backoff schedule
    # (MAX_CHUNK_RETRY_ATTEMPTS * CHUNK_RETRY_MAX_DELAY_SECONDS), nowhere
    # near the original bug's 7+ minutes (420s+).
    poll_bound = CHUNK_RETRY_MAX_DELAY_SECONDS * MAX_CHUNK_RETRY_ATTEMPTS + 10
    abandoned_at = None
    while time.monotonic() - t0 < poll_bound:
        if any(ok is False for ok, _ in gates["disk_io"].window):
            abandoned_at = time.monotonic() - t0
            break
        time.sleep(0.05)

    assert abandoned_at is not None, (
        f"chunk 1 was not abandoned within {poll_bound:.1f}s — expected "
        f"well under that, the original bug took 7+ minutes (420s+)")
    assert abandoned_at < 60, (
        f"chunk abandonment took {abandoned_at:.1f}s — still far too slow "
        f"even allowing generous margin; original bug was 420s+")

    # Give any in-flight report_chunk_result call(s) a brief moment to
    # settle, then confirm exactly one failure was ever filed — not a
    # storm of duplicates the way the pre-6C loop would have produced.
    time.sleep(0.5)
    disk_io_failures = sum(1 for ok, _ in gates["disk_io"].window if ok is False)
    assert disk_io_failures == 1, (
        f"expected exactly 1 disk_io failure sample for the abandoned "
        f"chunk, got {disk_io_failures} — a retry storm would have "
        f"produced dozens over the course of the original 7-minute loop")


TESTS = [
    test_bounded_retry_count,
    test_fast_path_on_missing_parent_directory,
    test_exponential_backoff_shape,
    test_single_failure_report_per_chunk,
    test_transient_race_still_recovers,
    test_reference_hardware_regression_end_to_end,
]


def main():
    passed = 0
    failed = 0
    for t in TESTS:
        try:
            t()
        except AssertionError as e:
            print(f"FAIL: {t.__name__} — {e}")
            failed += 1
        except Exception as e:
            print(f"ERROR: {t.__name__} — {type(e).__name__}: {e}")
            failed += 1
        else:
            print(f"PASS: {t.__name__}")
            passed += 1
    print(f"\n{passed}/{len(TESTS)} passed")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
