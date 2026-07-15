"""
tests/test_fleet_section3.py
─────────────────────────────
Unit tests for sync_engine.fleet_client's Section 3 (Fleet Coordination
Layer) logic, against an in-memory fake Firebase tree — no real network
calls, no real firebase_admin dependency required to run this file.

This is the Section 3 analog of tests/test_gate_section2.py's "unit test
the math in isolation (mock sensors)" approach (guide Table 17, step 2),
applied to the Fleet layer's pure logic instead of the AIMD math: token
lease bounding, refill capping, jitter bounds, and the stale-lease
reclaim's race-safety property.

Standalone script (no pytest dependency) — run with:
    python tests/test_fleet_section3.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import sync_engine.fleet_client as fleet_client  # noqa: E402


# ══════════════════════════════════════════════════════════════════════════
# Fake Firebase — an in-memory tree with just enough behavior to exercise
# fleet_client's logic: get/set/update read-modify a nested dict by
# "/"-separated path; transaction applies update_fn to the current value at
# a path and stores the result, single-threaded (no real race to simulate
# here — the race-safety being tested is fleet_client's *algorithm*, not
# actual concurrent Firebase access).
# ══════════════════════════════════════════════════════════════════════════
class FakeFirebase:
    def __init__(self):
        self.root = {}
        self.server_now_ms = 1_000_000_000_000.0  # arbitrary epoch-ms origin

    def _walk(self, path, create=False):
        node = self.root
        if not path:
            return node
        for part in path.split("/"):
            if create:
                node = node.setdefault(part, {})
            else:
                if not isinstance(node, dict) or part not in node:
                    return None
                node = node[part]
        return node

    def get(self, path):
        return self._walk(path)

    def set(self, path, value):
        parts = path.split("/")
        parent = self._walk("/".join(parts[:-1]), create=True)
        parent[parts[-1]] = value

    def update(self, path, data: dict):
        node = self._walk(path, create=True)
        node.update(data)

    def transaction(self, path, update_fn):
        cur = self.get(path)
        new_val = update_fn(cur)
        self.set(path, new_val)
        return new_val

    def server_now(self):
        return self.server_now_ms


def _install_fake(monkeypatch_target: FakeFirebase, device_name="TestDevice"):
    """Monkeypatches the Firebase-facing names fleet_client imported into
    its own namespace (`from .firebase_client import ...`), so no real
    firebase_admin / network access is required."""
    fleet_client._fb_get = lambda path: monkeypatch_target.get(path)
    fleet_client._fb_set = lambda path, value: monkeypatch_target.set(path, value)
    fleet_client._fb_update = lambda path, data: monkeypatch_target.update(path, data)
    fleet_client._fb_transaction = lambda path, fn: monkeypatch_target.transaction(path, fn)
    fleet_client._fb_server_now_ms = lambda probe_path="_meta/server_time_probe": monkeypatch_target.server_now()
    fleet_client.get_device_name = lambda: device_name
    fleet_client._sv_timestamp = lambda: monkeypatch_target.server_now()
    # Reset the module-level clock-skew cache between tests so one test's
    # fake server time doesn't leak into the next via the TTL cache.
    fleet_client._clock_skew_ms = 0.0
    fleet_client._clock_skew_valid_until = 0.0


def _fresh_fb():
    fb = FakeFirebase()
    _install_fake(fb)
    return fb


# ══════════════════════════════════════════════════════════════════════════
# 3.3 — try_lease
# ══════════════════════════════════════════════════════════════════════════

def test_lease_grants_full_amount_when_pool_sufficient():
    fb = _fresh_fb()
    fb.set("Fleet/proj/quota_tokens", 100)
    granted = fleet_client.try_lease("proj", 20)
    assert granted == 20, f"expected full grant of 20, got {granted}"
    assert fb.get("Fleet/proj/quota_tokens") == 80


def test_lease_grants_partial_amount_when_pool_insufficient():
    fb = _fresh_fb()
    fb.set("Fleet/proj/quota_tokens", 5)
    granted = fleet_client.try_lease("proj", 20)
    assert granted == 5, f"expected partial grant capped at pool size (5), got {granted}"
    assert fb.get("Fleet/proj/quota_tokens") == 0


def test_lease_grants_zero_when_pool_empty():
    fb = _fresh_fb()
    fb.set("Fleet/proj/quota_tokens", 0)
    granted = fleet_client.try_lease("proj", 10)
    assert granted == 0


def test_lease_records_device_bookkeeping_for_reclaim():
    fb = _fresh_fb()
    fb.set("Fleet/proj/quota_tokens", 100)
    fleet_client.try_lease("proj", 15)
    lease_entry = fb.get("Fleet/proj/leases/TestDevice")
    assert lease_entry is not None, "try_lease must record per-device lease bookkeeping"
    assert lease_entry["tokens"] == 15


def test_lease_never_grants_negative_pool_bootstraps_from_default():
    fb = _fresh_fb()
    # No quota_tokens written at all yet -> update_fn sees cur=None and
    # must bootstrap from DEFAULT_QUOTA_TOKENS_MAX, not crash or grant
    # unboundedly.
    granted = fleet_client.try_lease("proj", 5)
    assert granted == 5
    assert fb.get("Fleet/proj/quota_tokens") == fleet_client.DEFAULT_QUOTA_TOKENS_MAX - 5


# ══════════════════════════════════════════════════════════════════════════
# 3.2 — refill
# ══════════════════════════════════════════════════════════════════════════

def test_refill_adds_tokens_capped_at_max():
    fb = _fresh_fb()
    fb.set("Fleet/proj/quota_tokens", 90)
    fb.set("Fleet/proj/quota_tokens_max", 100)
    new_val = fleet_client.apply_token_refill("proj", elapsed_seconds=5, quota_refill_rate=10)
    assert new_val == 100, f"expected refill capped at max (100), got {new_val}"


def test_refill_does_not_exceed_max_from_below():
    fb = _fresh_fb()
    fb.set("Fleet/proj/quota_tokens", 10)
    fb.set("Fleet/proj/quota_tokens_max", 50)
    new_val = fleet_client.apply_token_refill("proj", elapsed_seconds=2, quota_refill_rate=5)
    assert new_val == 20, f"expected 10 + 2*5=20, got {new_val}"


# ══════════════════════════════════════════════════════════════════════════
# 3.4 — global cooldown
# ══════════════════════════════════════════════════════════════════════════

def test_cooldown_active_immediately_after_write():
    fb = _fresh_fb()
    ok = fleet_client.write_global_cooldown("proj", duration_seconds=60, reason="429")
    assert ok
    assert fleet_client.is_global_cooldown_active("proj") is True


def test_cooldown_inactive_after_expiry():
    fb = _fresh_fb()
    fleet_client.write_global_cooldown("proj", duration_seconds=10)
    fb.server_now_ms += 11_000  # advance fake server clock past expiry
    fleet_client._clock_skew_valid_until = 0.0  # force a fresh skew probe
    assert fleet_client.is_global_cooldown_active("proj") is False


def test_cooldown_inactive_when_never_set():
    fb = _fresh_fb()
    assert fleet_client.is_global_cooldown_active("proj") is False


# ══════════════════════════════════════════════════════════════════════════
# 3.5 — jitter
# ══════════════════════════════════════════════════════════════════════════

def test_resume_delay_within_expected_bounds():
    base = 5.0
    for _ in range(200):
        d = fleet_client.compute_resume_delay(base)
        assert base <= d <= base * 1.3 + 1e-9, f"resume_delay {d} out of [5.0, 6.5] bounds"


def test_resume_delay_is_never_below_base():
    base = 2.0
    delays = [fleet_client.compute_resume_delay(base) for _ in range(50)]
    assert min(delays) >= base


# ══════════════════════════════════════════════════════════════════════════
# 3.6 — stale lease reclaim
# ══════════════════════════════════════════════════════════════════════════

def test_reclaim_folds_stale_device_tokens_back_into_pool():
    fb = _fresh_fb()
    fb.set("Fleet/proj/quota_tokens", 50)
    fb.set("Fleet/proj/quota_tokens_max", 100)
    fb.set("Fleet/proj/leases/DeadDevice", {"tokens": 30, "last_heartbeat": fb.server_now_ms})
    fb.server_now_ms += 100_000  # far in the future -> DeadDevice is stale
    fleet_client._clock_skew_valid_until = 0.0
    devices, tokens = fleet_client.reclaim_stale_leases("proj", stale_after_seconds=10)
    assert devices == ["DeadDevice"], f"expected ['DeadDevice'], got {devices}"
    assert tokens == 30
    assert fb.get("Fleet/proj/quota_tokens") == 80, "pool must be credited the reclaimed tokens"
    assert fb.get("Fleet/proj/leases/DeadDevice")["tokens"] == 0, "reclaimed lease must be zeroed"


def test_reclaim_ignores_fresh_heartbeats():
    fb = _fresh_fb()
    fb.set("Fleet/proj/quota_tokens", 50)
    fb.set("Fleet/proj/leases/AliveDevice", {"tokens": 20, "last_heartbeat": fb.server_now_ms})
    fleet_client._clock_skew_valid_until = 0.0
    devices, tokens = fleet_client.reclaim_stale_leases("proj", stale_after_seconds=100)
    assert devices == [], f"a fresh heartbeat must not be reclaimed, got {devices}"
    assert tokens == 0
    assert fb.get("Fleet/proj/quota_tokens") == 50, "pool must be untouched"


def test_reclaim_is_idempotent_on_double_call():
    """guide 3.6: 'idempotent, safe to race' — calling reclaim twice on the
    same already-reclaimed stale device must credit the pool only once."""
    fb = _fresh_fb()
    fb.set("Fleet/proj/quota_tokens", 50)
    fb.set("Fleet/proj/quota_tokens_max", 1000)
    fb.set("Fleet/proj/leases/DeadDevice", {"tokens": 30, "last_heartbeat": fb.server_now_ms})
    fb.server_now_ms += 100_000
    fleet_client._clock_skew_valid_until = 0.0
    fleet_client.reclaim_stale_leases("proj", stale_after_seconds=10)
    pool_after_first = fb.get("Fleet/proj/quota_tokens")
    # Second pass: DeadDevice's lease is already zeroed, so no re-credit.
    fleet_client._clock_skew_valid_until = 0.0
    devices2, tokens2 = fleet_client.reclaim_stale_leases("proj", stale_after_seconds=10)
    assert tokens2 == 0, "already-reclaimed lease must not be credited twice"
    assert fb.get("Fleet/proj/quota_tokens") == pool_after_first


TESTS = [
    test_lease_grants_full_amount_when_pool_sufficient,
    test_lease_grants_partial_amount_when_pool_insufficient,
    test_lease_grants_zero_when_pool_empty,
    test_lease_records_device_bookkeeping_for_reclaim,
    test_lease_never_grants_negative_pool_bootstraps_from_default,
    test_refill_adds_tokens_capped_at_max,
    test_refill_does_not_exceed_max_from_below,
    test_cooldown_active_immediately_after_write,
    test_cooldown_inactive_after_expiry,
    test_cooldown_inactive_when_never_set,
    test_resume_delay_within_expected_bounds,
    test_resume_delay_is_never_below_base,
    test_reclaim_folds_stale_device_tokens_back_into_pool,
    test_reclaim_ignores_fresh_heartbeats,
    test_reclaim_is_idempotent_on_double_call,
]


def main():
    failures = 0
    for t in TESTS:
        try:
            t()
            print(f"PASS  {t.__name__}")
        except AssertionError as e:
            failures += 1
            print(f"FAIL  {t.__name__}: {e}")
        except Exception as e:
            failures += 1
            print(f"ERROR {t.__name__}: {type(e).__name__}: {e}")
    print(f"\n{len(TESTS) - failures}/{len(TESTS)} passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
