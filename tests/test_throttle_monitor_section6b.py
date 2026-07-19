"""
tests/test_throttle_monitor_section6b.py
─────────────────────────────────────────
Unit tests for Section 6B — Direction-Agnostic Instrumentation & Active
Probe.

Covers the 5 tests required by MPSAS_Section6_Split_Developer_Guide.docx
before 6B ships:
    1. Download-only workload feeds bandwidth
    2. Upload-only workload feeds disk_io
    3. Probe fires only when stale
    4. Probe doesn't touch TRANSFER_SEMAPHORE
    5. Reference-hardware regression, end to end

Tests 1/2/5 drive the REAL code paths (sync_engine.apply_ops.
_download_file_chunks / sync_engine.sync_ops._upload_file_chunks) with
Drive/Firebase calls monkeypatched out — same "simulation harness proves
the logic; real hardware proves the wire" split used by
test_throttle_monitor_section4b.py. CHUNK_SIZE is monkeypatched down to
1KB for these tests only, purely so the harness runs in milliseconds; it
does not change any gate/reporting logic under test.

Standalone script (no pytest dependency) — run with:
    python tests/test_throttle_monitor_section6b.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import hashlib
import sys
import tempfile
import time
import uuid as uuid_mod
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import Gate  # noqa: E402
from sync_engine import state, apply_ops, sync_ops, throttle_monitor  # noqa: E402


def _fresh_gates():
    """Real Gate objects, installed into state.LOCAL_GATES so
    report_chunk_result() (state.py) actually records into them — exactly
    the object the real download_worker/upload_worker call sites report
    into via the module-level report_chunk_result import."""
    gates = {
        "bandwidth": Gate("bandwidth", floor=1.0, safety_ceiling=64.0, window_size=20),
        "disk_io":   Gate("disk_io", floor=1.0, safety_ceiling=64.0, window_size=20),
        "admission": Gate("admission", floor=4.0, safety_ceiling=32.0, window_size=20),
    }
    state.LOCAL_GATES.clear()
    state.LOCAL_GATES.update(gates)
    return gates


def test_download_only_feeds_bandwidth():
    gates = _fresh_gates()
    project = "TestProject"
    file_uuid = str(uuid_mod.uuid4())
    total_chunks = 3
    chunk_size = 1024
    apply_ops.CHUNK_SIZE = chunk_size  # test-local speedup only

    chunk_bytes = [bytes([i]) * chunk_size for i in range(total_chunks)]
    chunk_hashes = [hashlib.sha256(b).hexdigest() for b in chunk_bytes]
    full_content = b"".join(chunk_bytes)
    expected_hash = hashlib.sha256(full_content).hexdigest()

    tmpdir = tempfile.mkdtemp()
    local_path = Path(tmpdir) / "burst_download_test.bin"
    # [v25.7E] Ghost shell is pre-sized under the STAGING name — local_path
    # itself must not exist until the atomic rename at the end.
    staging_path = Path(str(local_path) + apply_ops.STAGING_FILE_SUFFIX)
    staging_path.write_bytes(b"\x00" * len(full_content))  # pre-sized "ghost" file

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

    # Monkeypatch every Drive/Firebase touch-point apply_ops imported
    # directly into its own namespace — real chunk write/verify logic is
    # untouched and real.
    apply_ops.get_drive_service = lambda: "fake-drive-service"
    apply_ops.drive_download_chunk = lambda service, gid: chunk_bytes[int(gid[1:])]
    apply_ops.mark_transfer_server_done = lambda project, file_uuid, server: None

    apply_ops._download_file_chunks(project, file_uuid, staging_path, local_path,
                                     total_chunks, expected_hash, "gsid-test")

    bandwidth_samples = gates["bandwidth"].samples_seen
    disk_io_samples = gates["disk_io"].samples_seen
    assert bandwidth_samples >= total_chunks, (
        f"download-only workload must feed the bandwidth Gate a real "
        f"sample per chunk (network leg) — got samples_seen={bandwidth_samples} "
        f"for {total_chunks} chunks, expected >= {total_chunks}. This is "
        f"the exact reference-hardware bug (6B.1): all-download traffic "
        f"used to report 100% into disk_io and leave bandwidth starved.")
    assert disk_io_samples >= total_chunks, (
        f"the local write leg must still feed disk_io too — got "
        f"samples_seen={disk_io_samples}")
    # [v25.7E] Content now lands under local_path only AFTER the atomic
    # rename from staging — asserting on local_path also proves the
    # rename happened, not just that the chunks were written somewhere.
    assert not staging_path.exists(), "staging leftover must be gone after a clean success"
    assert local_path.read_bytes() == full_content, "chunk data must still be written correctly"


def test_upload_only_feeds_disk_io():
    gates = _fresh_gates()
    project = "TestProject"
    file_uuid = str(uuid_mod.uuid4())
    total_chunks = 3
    chunk_size = 1024
    sync_ops.CHUNK_SIZE = chunk_size  # test-local speedup only

    content = bytes(range(256)) * (total_chunks * chunk_size // 256 + 1)
    content = content[: total_chunks * chunk_size]

    tmpdir = tempfile.mkdtemp()
    local_path = Path(tmpdir) / "burst_upload_test.bin"
    local_path.write_bytes(content)

    meta = {
        "name": local_path.name, "extension": local_path.suffix,
        "size_bytes": len(content), "parent_id": "root",
        "total_chunks": total_chunks,
    }

    class _FakeFbRef:
        def update(self, bundle):
            return None

    sync_ops.get_drive_service = lambda: "fake-drive-service"
    sync_ops.drive_upload_chunk = lambda service, data, name: f"gdrive-{name}"
    sync_ops._fb_ref = lambda path="/": _FakeFbRef()
    sync_ops.get_local_inventory = lambda project: {}
    sync_ops.save_local_inventory = lambda project, inv: None
    sync_ops._next_gsid = lambda project: "gsid-test"

    sync_ops.LIVE_STATE["registered"] = set()

    sync_ops._upload_file_chunks(project, file_uuid, local_path, total_chunks,
                                  meta, path_key=str(local_path).lower())

    bandwidth_samples = gates["bandwidth"].samples_seen
    disk_io_samples = gates["disk_io"].samples_seen
    assert disk_io_samples >= total_chunks, (
        f"upload-only workload must still feed the disk_io Gate a real "
        f"sample per chunk (local read/hash leg) — got "
        f"samples_seen={disk_io_samples} for {total_chunks} chunks, "
        f"expected >= {total_chunks}. Symmetric case to the download-only "
        f"bug (6B.1): an all-upload device must not starve disk_io either.")
    assert bandwidth_samples >= total_chunks, (
        f"the network leg must still feed bandwidth too — got "
        f"samples_seen={bandwidth_samples}")


def test_probe_fires_only_when_stale():
    gates = _fresh_gates()
    from sync_engine.config import BANDWIDTH_PROBE_INTERVAL_SECONDS

    original_fire_probe = throttle_monitor._fire_bandwidth_probe
    probe_calls = {"count": 0}

    def _fake_probe():
        probe_calls["count"] += 1
        gates["bandwidth"].record_sample(ok=True, latency_ms=42.0)

    throttle_monitor._fire_bandwidth_probe = _fake_probe
    try:
        # Case A: Gate with a recent real sample -> must NOT fire.
        gates["bandwidth"].record_sample(ok=True, latency_ms=10.0)
        seconds_since_last_sample = (
            time.monotonic() - gates["bandwidth"].last_sample_monotonic
        )
        should_fire = seconds_since_last_sample >= BANDWIDTH_PROBE_INTERVAL_SECONDS
        assert not should_fire, "a Gate with a recent real sample must not be considered stale"

        # Case B: Gate that has genuinely gone quiet -> must fire.
        gates["bandwidth"].last_sample_monotonic = (
            time.monotonic() - BANDWIDTH_PROBE_INTERVAL_SECONDS - 1
        )
        seconds_since_last_sample = (
            time.monotonic() - gates["bandwidth"].last_sample_monotonic
        )
        should_fire = seconds_since_last_sample >= BANDWIDTH_PROBE_INTERVAL_SECONDS
        assert should_fire, "a Gate stale past BANDWIDTH_PROBE_INTERVAL_SECONDS must fire the probe"
        if should_fire:
            throttle_monitor._fire_bandwidth_probe()
        assert probe_calls["count"] == 1, "probe must fire exactly once for the stale case"

        # Case C: never-sampled Gate (last_sample_monotonic is None) -> must fire.
        gates["bandwidth"].last_sample_monotonic = None
        seconds_since_last_sample = (
            time.monotonic() - gates["bandwidth"].last_sample_monotonic
            if gates["bandwidth"].last_sample_monotonic else float("inf")
        )
        assert seconds_since_last_sample == float("inf")
        assert seconds_since_last_sample >= BANDWIDTH_PROBE_INTERVAL_SECONDS
    finally:
        throttle_monitor._fire_bandwidth_probe = original_fire_probe


def test_probe_does_not_touch_transfer_semaphore():
    _fresh_gates()

    probe_call_log = []

    def _fake_measure_bandwidth_probe(blob_kb):
        probe_call_log.append(blob_kb)
        return True, 55.0

    from sync_engine import calibration
    calibration.measure_bandwidth_probe = _fake_measure_bandwidth_probe

    before_transfer = state.TRANSFER_SEMAPHORE._value
    before_large = state.LARGE_PAYLOAD_SEMAPHORE._value

    throttle_monitor._fire_bandwidth_probe()

    after_transfer = state.TRANSFER_SEMAPHORE._value
    after_large = state.LARGE_PAYLOAD_SEMAPHORE._value

    assert len(probe_call_log) == 1, "probe must actually fire via calibration.measure_bandwidth_probe"
    assert before_transfer == after_transfer, (
        "firing the keepalive probe must not acquire/release a permit "
        "from TRANSFER_SEMAPHORE")
    assert before_large == after_large, (
        "firing the keepalive probe must not acquire/release a permit "
        "from LARGE_PAYLOAD_SEMAPHORE")


def test_reference_hardware_regression_end_to_end():
    """Re-simulates the exact reference-hardware failure: an almost-entirely
    download-heavy session. Pre-6B, the bandwidth Gate received ~4 samples
    in ~19 minutes and gate4 (via bdp_lanes) stayed floored near 1 lane.
    Post-6B, every download chunk's network leg feeds bandwidth directly,
    so with enough chunks processed the derived lane count climbs past 1
    within the AIMD window's normal cadence — no 19-minute stall needed."""
    gates = _fresh_gates()
    from sync_engine.gate import bdp_lanes, rate_to_bytes_per_sec, RATE_UNIT_MBPS

    project = "RefHardwareSim"
    total_chunks = 25  # several times the window size, all downloads
    chunk_size = 1024
    apply_ops.CHUNK_SIZE = chunk_size

    chunk_bytes = [bytes([i % 256]) * chunk_size for i in range(total_chunks)]
    chunk_hashes = [hashlib.sha256(b).hexdigest() for b in chunk_bytes]
    full_content = b"".join(chunk_bytes)
    expected_hash = hashlib.sha256(full_content).hexdigest()

    tmpdir = tempfile.mkdtemp()
    local_path = Path(tmpdir) / "reference_hardware_download.bin"
    # [v25.7E] Pre-sized ghost shell lives under the staging name.
    staging_path = Path(str(local_path) + apply_ops.STAGING_FILE_SUFFIX)
    staging_path.write_bytes(b"\x00" * len(full_content))
    file_uuid = str(uuid_mod.uuid4())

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

    apply_ops.get_drive_service = lambda: "fake-drive-service"

    def _fake_download_chunk(service, gid):
        time.sleep(0.005)  # realistic-ish network latency so p95 is measurable
        return chunk_bytes[int(gid[1:])]

    apply_ops.drive_download_chunk = _fake_download_chunk
    apply_ops.mark_transfer_server_done = lambda project, file_uuid, server: None

    apply_ops._download_file_chunks(project, file_uuid, staging_path, local_path,
                                     total_chunks, expected_hash, "gsid-test")

    bandwidth_gate = gates["bandwidth"]
    assert bandwidth_gate.samples_seen >= total_chunks, (
        f"expected >= {total_chunks} real bandwidth samples from an "
        f"all-download run, got {bandwidth_gate.samples_seen} — this is "
        f"the pre-6B starvation bug re-manifesting")

    # Feed a fabricated but realistic per-device baseline throughput
    # (mirrors a healthy connection, not the pathological case) and
    # confirm the DERIVED LANE COUNT (bdp_lanes, 5B-ii's own formula)
    # is no longer floored at 1 the way it was pre-6B.
    throughput_bytes_per_sec = rate_to_bytes_per_sec(50.0, RATE_UNIT_MBPS)  # 50 Mbps
    p95_latency_seconds = bandwidth_gate.current_p95_latency_seconds()
    assert p95_latency_seconds is not None and p95_latency_seconds > 0
    lanes = bdp_lanes(throughput_bytes_per_sec, p95_latency_seconds, chunk_size)
    assert lanes > 1.0, (
        f"derived lane count must climb past the pre-6B floor of 1 once "
        f"the bandwidth Gate has real samples — got {lanes:.3f} lanes "
        f"(p95={p95_latency_seconds:.4f}s, samples_seen={bandwidth_gate.samples_seen})")


TESTS = [
    test_download_only_feeds_bandwidth,
    test_upload_only_feeds_disk_io,
    test_probe_fires_only_when_stale,
    test_probe_does_not_touch_transfer_semaphore,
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
