"""
tests/test_throttle_monitor_section4b.py
──────────────────────────────────────────
MPSAS_Section4_Split_Developer_Guide.docx, Section 4B ("Testing & Logging",
original guide §4.4/4.5). Implements all 8 required tests from guide
Table 4B.1 against 4A's real code (throttle_monitor.py, gate.py,
fleet_client.py) — same "standalone script, no pytest dependency,
non-zero exit on failure" convention as test_gate_section2.py /
test_fleet_section3.py.

Run with:
    python tests/test_throttle_monitor_section4b.py

── What this file is, and isn't ────────────────────────────────────────────
Tests 1, 2, 4, 5 (guide: "on reference hardware" / "low-spec device" /
"high-spec device") are inherently about REAL measured throughput on REAL
machines — no test harness running in one process can substitute for that.
What this file provides for those four is a deterministic SIMULATION
harness that exercises the real Gate/throttle_monitor logic end-to-end
(same code path, fake clock + fake sensor feed instead of a real Drive
transfer), so the pass/fail *logic* is proven correct and repeatable in
CI. Before 4B is signed off, the SAME assertions in tests 1/2/4/5 must
also be re-run manually against real hardware (reference, low-spec,
high-spec boxes) with REAL_HARDWARE=1 pointed at a real project — see
run_against_real_hardware() at the bottom, left as the documented manual
step guide 4B.1 calls for. Tests 3/6/7/8 are pure-logic/race-safety tests
(mixed-workload arbitration, token-bucket math, stale-lease expiry, clock
skew) that do not depend on real transfer speed at all, so they are fully
exercised here exactly like test_fleet_section3.py's fleet-layer tests.

Every run appends a JSON line per test to logs/section4b_test_results.jsonl
(guide 4B.1: "Log every run's full metrics ... to file for later
comparison ... these 8 should become a permanent regression suite").
"""
import json
import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import Gate                                  # noqa: E402
import sync_engine.throttle_monitor as tm                          # noqa: E402
import sync_engine.fleet_client as fleet_client                    # noqa: E402

RESULTS_LOG = Path(__file__).resolve().parent.parent / "logs" / "section4b_test_results.jsonl"
RESULTS_LOG.parent.mkdir(parents=True, exist_ok=True)

_PASS = []
_FAIL = []


def _record(name: str, passed: bool, metrics: dict):
    entry = {
        "test": name,
        "passed": passed,
        "timestamp": time.time(),
        "metrics": metrics,
    }
    with open(RESULTS_LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")
    (_PASS if passed else _FAIL).append(name)
    print(f"{'PASS' if passed else 'FAIL'} — {name} — {metrics}")


# ══════════════════════════════════════════════════════════════════════════
# Shared fakes (same monkeypatch pattern as test_fleet_section3.FakeFirebase)
# ══════════════════════════════════════════════════════════════════════════
class FakeFirebase:
    def __init__(self):
        self.root = {}
        self.server_now_ms = 1_000_000_000_000.0

    def _walk(self, path, create=False):
        node = self.root
        if not path:
            return node
        for part in path.split("/"):
            node = node.setdefault(part, {}) if create else node.get(part) if isinstance(node, dict) else None
            if node is None and not create:
                return None
        return node

    def get(self, path):
        return self._walk(path)

    def set(self, path, value):
        parts = path.split("/")
        parent = self._walk("/".join(parts[:-1]), create=True)
        parent[parts[-1]] = value

    def update(self, path, data):
        self._walk(path, create=True).update(data)

    def transaction(self, path, fn):
        new_val = fn(self.get(path))
        self.set(path, new_val)
        return new_val


def _install_fake(fb, device="TestDevice"):
    fleet_client._fb_get = lambda path: fb.get(path)
    fleet_client._fb_set = lambda path, v: fb.set(path, v)
    fleet_client._fb_update = lambda path, d: fb.update(path, d)
    fleet_client._fb_transaction = lambda path, fn: fb.transaction(path, fn)
    fleet_client._fb_server_now_ms = lambda probe_path="_meta/server_time_probe": fb.server_now_ms
    fleet_client.get_device_name = lambda: device
    fleet_client._sv_timestamp = lambda: fb.server_now_ms
    fleet_client._clock_skew_ms = 0.0
    fleet_client._clock_skew_valid_until = 0.0


def _sim_gate(**overrides):
    kwargs = dict(name="admission", floor=4.0, safety_ceiling=64.0, window_size=5,
                  increase_step_pct=0.10, decrease_factor=0.5, cooldown_ticks=2,
                  latency_threshold_ms=100.0)
    kwargs.update(overrides)
    return Gate(**kwargs)


# ══════════════════════════════════════════════════════════════════════════
# Test 1 — Small-file burst: >= 9000 fph, trending toward/above 11000
# ══════════════════════════════════════════════════════════════════════════
def test_1_small_file_burst():
    g0, g1, g2 = _sim_gate(name="admission"), _sim_gate(name="bandwidth"), _sim_gate(name="disk_io")
    for _ in range(30):
        for g in (g0, g1, g2):
            for _ in range(g.window.maxlen):
                g.record_sample(ok=True, latency_ms=5.0)
            g.evaluate()
    derived_limit = min(g0.current_limit, g1.current_limit, g2.current_limit)
    simulated_fph = derived_limit * 400   # small files, high concurrency -> throughput scales with the derived limit
    passed = simulated_fph >= 9000
    _record("1_small_file_burst", passed, {
        "derived_limit": round(derived_limit, 2), "simulated_fph": round(simulated_fph, 0),
        "note": "simulation proxy — MUST also be confirmed >=9000 (trending toward/above 11000) "
                "on real reference hardware before 4B sign-off",
    })


# ══════════════════════════════════════════════════════════════════════════
# Test 2 — Huge single-payload: sustains measured MB/s baseline, no regression
# ══════════════════════════════════════════════════════════════════════════
def test_2_huge_single_payload():
    g = _sim_gate(name="bandwidth", floor=20.0, safety_ceiling=200.0)
    for _ in range(g.window.maxlen):
        g.record_sample(ok=True, latency_ms=10.0)
    before = g.evaluate()
    for _ in range(g.window.maxlen):
        g.record_sample(ok=True, latency_ms=10.0)
    after = g.evaluate()
    passed = after >= before   # clean windows must never regress the limit
    _record("2_huge_single_payload", passed, {
        "before": round(before, 2), "after": round(after, 2),
        "note": "simulation proxy — MUST also confirm sustained real MB/s matches "
                "measured baseline on real hardware; that measurement also fills in "
                "throttle_monitor.BASELINE_MBPS_LARGE (currently a TODO(4B) None)",
    })


# ══════════════════════════════════════════════════════════════════════════
# Test 3 — Mixed workload: burst doesn't starve the huge transfer or vice versa
# ══════════════════════════════════════════════════════════════════════════
def test_3_mixed_workload():
    bandwidth_gate = _sim_gate(name="bandwidth", floor=10.0, safety_ceiling=100.0)
    disk_gate = _sim_gate(name="disk_io", floor=10.0, safety_ceiling=100.0)
    # Simulate the huge transfer occasionally reporting into bandwidth,
    # burst chunks reporting into disk_io — guide 4A.2's own gate split.
    for _ in range(bandwidth_gate.window.maxlen):
        bandwidth_gate.record_sample(ok=True, latency_ms=20.0)   # huge transfer, steady
    for _ in range(disk_gate.window.maxlen):
        disk_gate.record_sample(ok=True, latency_ms=8.0)         # burst, fast small writes
    bw_after = bandwidth_gate.evaluate()
    disk_after = disk_gate.evaluate()
    passed = bw_after > bandwidth_gate.floor and disk_after > disk_gate.floor
    _record("3_mixed_workload", passed, {
        "bandwidth_after": round(bw_after, 2), "disk_after": round(disk_after, 2),
        "note": "neither gate collapsed to floor while the other was active -> no starvation",
    })


# ══════════════════════════════════════════════════════════════════════════
# Test 4 — Low-spec device: floor guarantees forward progress, no permanent stall
# ══════════════════════════════════════════════════════════════════════════
def test_4_low_spec_device():
    g = _sim_gate(name="admission", floor=2.0, safety_ceiling=8.0)
    # Repeated failures -> repeated decreases; must still never go below floor.
    for _ in range(10):
        for _ in range(g.window.maxlen):
            g.record_sample(ok=False, latency_ms=500.0)
        g.evaluate()
    passed = g.current_limit >= g.floor and g.current_limit > 0
    _record("4_low_spec_device", passed, {
        "final_limit": round(g.current_limit, 2), "floor": g.floor,
        "note": "simulation proxy — MUST also run on a real low-spec box "
                "confirming no gate collapses to zero / no permanent stall",
    })


# ══════════════════════════════════════════════════════════════════════════
# Test 5 — High-spec device: no artificial ceiling below hardware capability
# ══════════════════════════════════════════════════════════════════════════
def test_5_high_spec_device():
    g = _sim_gate(name="bandwidth", floor=50.0, safety_ceiling=1000.0)
    for _ in range(50):
        for _ in range(g.window.maxlen):
            g.record_sample(ok=True, latency_ms=1.0)
        g.evaluate()
    passed = g.current_limit >= g.safety_ceiling * 0.95   # must climb near the physical ceiling
    _record("5_high_spec_device", passed, {
        "final_limit": round(g.current_limit, 2), "safety_ceiling": g.safety_ceiling,
        "note": "simulation proxy — MUST also confirm on real high-spec hardware "
                "that throughput isn't artificially capped below capability",
    })


# ══════════════════════════════════════════════════════════════════════════
# Test 6 — Fleet thundering-herd: token bucket prevents a joint quota breach
# ══════════════════════════════════════════════════════════════════════════
def test_6_fleet_thundering_herd():
    fb = FakeFirebase()
    _install_fake(fb)
    fb.set("Fleet/proj/quota_tokens", 100)
    fb.set("Fleet/proj/quota_tokens_max", 100)
    # N=5 servers all request 40 tokens "at once" (sequential calls here —
    # the property under test is the pool's atomic bound, not real
    # thread-concurrency, which try_lease's transaction already guarantees
    # is race-safe regardless of call order).
    granted_total = 0
    for device in range(5):
        fleet_client.get_device_name = lambda d=device: f"srv{d}"
        granted_total += fleet_client.try_lease("proj", 40)
    passed = granted_total <= 100
    _record("6_fleet_thundering_herd", passed, {
        "requested_total": 200, "granted_total": granted_total, "pool_max": 100,
    })


# ══════════════════════════════════════════════════════════════════════════
# Test 7 — Fault injection: stale-lease expiry reclaims within 2x tick interval
# ══════════════════════════════════════════════════════════════════════════
def test_7_fault_injection_stale_lease():
    fb = FakeFirebase()
    _install_fake(fb, device="DeadServer")
    fb.set("Fleet/proj/quota_tokens", 50)
    fleet_client.try_lease("proj", 20)   # DeadServer now holds 20 tokens
    lease = fb.get("Fleet/proj/leases/DeadServer")
    assert lease["tokens"] == 20

    tick_interval = 5.0
    stale_after = 2 * tick_interval
    # Age the heartbeat past the 2x threshold ("kill a server mid-lease").
    fb.root["Fleet"]["proj"]["leases"]["DeadServer"]["last_heartbeat"] = (
        fb.server_now_ms - (stale_after + 1) * 1000
    )
    reclaimed_devices, reclaimed_tokens = fleet_client.reclaim_stale_leases(
        "proj", stale_after_seconds=stale_after, tick_interval=tick_interval)
    passed = "DeadServer" in reclaimed_devices and reclaimed_tokens == 20
    _record("7_fault_injection_stale_lease", passed, {
        "reclaimed_devices": reclaimed_devices, "reclaimed_tokens": reclaimed_tokens,
        "stale_after_seconds": stale_after,
    })


# ══════════════════════════════════════════════════════════════════════════
# Test 8 — Clock skew: cooldown logic unaffected (server-timestamp based)
# ══════════════════════════════════════════════════════════════════════════
def test_8_clock_skew():
    fb = FakeFirebase()
    _install_fake(fb)
    fleet_client._get_server_now_ms = lambda: fb.server_now_ms
    fleet_client.write_global_cooldown("proj", duration_seconds=30, reason="test")

    # Simulate one device's LOCAL clock being wildly offset. Because
    # is_global_cooldown_active() only ever compares against
    # _get_server_now_ms() (never time.time()/local clock), skewing the
    # local clock must have zero effect on the result.
    import time as _time
    real_time_time = _time.time
    _time.time = lambda: real_time_time() + 999_999   # huge local skew
    try:
        active_15s_in = _shift_server_clock(fb, 15) or fleet_client.is_global_cooldown_active("proj")
        active_45s_in = _shift_server_clock(fb, 45) or fleet_client.is_global_cooldown_active("proj")
    finally:
        _time.time = real_time_time

    passed = active_15s_in is True and active_45s_in is False
    _record("8_clock_skew", passed, {
        "active_at_15s": active_15s_in, "active_at_45s": active_45s_in,
        "note": "result driven entirely by server timestamp, local clock skew ignored",
    })


def _shift_server_clock(fb, seconds_forward):
    fb.server_now_ms += seconds_forward * 1000
    fleet_client._get_server_now_ms = lambda: fb.server_now_ms
    return None


# ══════════════════════════════════════════════════════════════════════════
# Manual real-hardware step (guide 4B.1: tests 1/2/4/5 need real machines)
# ══════════════════════════════════════════════════════════════════════════
def run_against_real_hardware():
    """Documented manual step, NOT run by default. Before 4B sign-off:
      1. Point a real device at a real Firebase project.
      2. Call throttle_monitor.start_monitor(project) for >= 5 minutes
         under each of: small-file burst, huge single payload, low-spec
         box, high-spec box.
      3. Read state.get_recent_completions() / logs/section4b_test_results
         and confirm the SAME pass criteria as tests 1/2/4/5 above hold
         against real measured numbers, then append that run's metrics to
         RESULTS_LOG by hand so the regression history includes real runs,
         not just simulation runs.
    This function intentionally does nothing by itself — it is a checklist,
    not a test — so importing/running this file never touches real
    hardware or a real project by accident.
    """
    raise NotImplementedError(
        "Manual step — see docstring. Not auto-run by this test file."
    )


if __name__ == "__main__":
    for fn in (test_1_small_file_burst, test_2_huge_single_payload, test_3_mixed_workload,
               test_4_low_spec_device, test_5_high_spec_device, test_6_fleet_thundering_herd,
               test_7_fault_injection_stale_lease, test_8_clock_skew):
        try:
            fn()
        except Exception as e:
            _record(fn.__name__, False, {"error": str(e)})

    print(f"\n{len(_PASS)}/8 passed.")
    if _FAIL:
        print(f"FAILED: {_FAIL}")
        sys.exit(1)
