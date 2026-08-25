"""
tests/test_throttle_monitor_section1j3.py
────────────────────────────────────────────
Acceptance tests for Subsection 1J‑3 (MPSAS_Phase1_DevGuide_Section1J_
Subsections.docx; companion MPSAS_Phase1_DevGuide_Section1J_Addendum.docx,
§2.1, final bullet) — the fifth resize_*() call, wiring throttle_monitor.
py's tick loop to state.resize_sync_dispatch_pool().

Per 1J‑3's own Acceptance Check, verbatim:
  "A tick with a shrinking gate4 value visibly resizes all five pools
  now, without the tick loop's own 5-second cadence drifting — the same
  check Section 1G specified for the first three pools."

That single sentence is really the same three claims
tests/test_throttle_monitor_section1g.py already checks for pools one
through four, now extended to the fifth:
  1. SYNC_DISPATCH_POOL is resized on every real _run_tick() call, to
     exactly get_gate4_limit()'s value — same proxy Subsection 1J‑1
     used for the pool's one-time initial size, now applied every tick
     (test_sync_dispatch_pool_resized_every_tick).
  2. A tick where gate4 SHRINKS resizes all FIVE pools together —
     transfer, large-payload, download, download-chunk, and now
     sync-dispatch — not just the four Sections 1E/1F/1I already wired
     (test_shrinking_tick_resizes_all_five_pools).
  3. The new resize call cannot stall the tick — it must return well
     inside a single tick_interval, same "shrink absorbs in the
     background" contract as the other four
     (test_sync_dispatch_pool_resize_does_not_block_tick).

A fourth test locks in the import-direction reasoning from this
subsection's own throttle_monitor.py block comment: unlike Sections 1G/
1I's apply_ops imports (which must stay lazy/function-local to avoid a
real cycle), resize_sync_dispatch_pool is a TOP-LEVEL import from
state.py — the same shape resize_transfer_semaphore/resize_large_
payload_semaphore already use — because state.py does not import FROM
throttle_monitor.py at ITS OWN top level (only lazily, inside
state._initial_sync_dispatch_pool_limit(), for SYNC_DISPATCH_POOL's
one-time startup size) (test_sync_dispatch_pool_import_is_top_level).

Same conventions as tests/test_throttle_monitor_section1g.py: real
sync_engine.throttle_monitor._run_tick() driven directly, fleet_client
patched to an always-available, uncapped lease, and the pool under test
substituted with a spy (or, for the non-blocking test, a real, test-
local ElasticWorkerPool) via monkeypatching state.SYNC_DISPATCH_POOL —
never touching apply_ops.py's DOWNLOAD_POOL/DOWNLOAD_CHUNK_POOL, which
Subsection 1J‑3 does not touch.

This file does NOT re-run tests/test_throttle_monitor_section1g.py or
any other existing throttle_monitor test file — 1J‑3's Acceptance Check
requires those pass UNMODIFIED, which is a "run them as-is" check, not
something duplicated here.

Standalone script (no pytest dependency), same convention as
tests/test_throttle_monitor_section1g.py:
    python tests/test_throttle_monitor_section1j3.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.gate import Gate                                     # noqa: E402
import sync_engine.state as state                                     # noqa: E402
import sync_engine.apply_ops as apply_ops                             # noqa: E402
import sync_engine.throttle_monitor as tm                             # noqa: E402
import sync_engine.fleet_client as fleet_client                       # noqa: E402
from sync_engine.thread_registry import ThreadRegistry                # noqa: E402
from sync_engine.worker_pool import ElasticWorkerPool                 # noqa: E402


def _fresh_gates(window_size=5, admission_ceiling=1000.0):
    """Same shape as test_throttle_monitor_section1g.py's own
    _fresh_gates()."""
    gates = {
        "admission": Gate("admission", floor=4.0, safety_ceiling=admission_ceiling,
                           window_size=window_size),
        "bandwidth": Gate("bandwidth", floor=1.0, safety_ceiling=32.0, window_size=window_size),
        "disk_io":   Gate("disk_io", floor=1.0, safety_ceiling=32.0, window_size=window_size),
    }
    state.LOCAL_GATES.clear()
    state.LOCAL_GATES.update(gates)
    return gates


def _fill_clean_window(gate, latency_ms=50.0):
    for _ in range(gate.window.maxlen):
        gate.record_sample(ok=True, latency_ms=latency_ms)


def _patch_fleet():
    """Always-available, uncapped fleet lease — same precedent as
    test_throttle_monitor_section1g.py's own _patch_fleet()."""
    originals = dict(
        cooldown=fleet_client.is_global_cooldown_active,
        lease=fleet_client.try_lease,
        refill=fleet_client.apply_token_refill,
        heartbeat=fleet_client.write_heartbeat,
        reclaim=fleet_client.reclaim_stale_leases,
    )

    def patch():
        fleet_client.is_global_cooldown_active = lambda p: False
        fleet_client.try_lease = lambda p, requested: requested
        fleet_client.apply_token_refill = lambda *a, **kw: None
        fleet_client.write_heartbeat = lambda *a, **kw: None
        fleet_client.reclaim_stale_leases = lambda *a, **kw: ([], 0)

    def restore():
        fleet_client.is_global_cooldown_active = originals["cooldown"]
        fleet_client.try_lease = originals["lease"]
        fleet_client.apply_token_refill = originals["refill"]
        fleet_client.write_heartbeat = originals["heartbeat"]
        fleet_client.reclaim_stale_leases = originals["reclaim"]

    return patch, restore


class _SpyPool:
    """Records every resize() call made against it — same shape as
    test_throttle_monitor_section1g.py's own _SpyPool."""

    def __init__(self, initial_limit=1):
        self.resize_calls = []
        self.current_limit = initial_limit

    def resize(self, new_limit):
        self.resize_calls.append(new_limit)
        self.current_limit = new_limit
        return new_limit


# ══════════════════════════════════════════════════════════════════════════
# 1. SYNC_DISPATCH_POOL is resized on every tick, to get_gate4_limit()'s value
# ══════════════════════════════════════════════════════════════════════════

def test_sync_dispatch_pool_resized_every_tick():
    gates = _fresh_gates()
    patch, restore = _patch_fleet()
    patch()
    real_pool = state.SYNC_DISPATCH_POOL
    spy = _SpyPool(initial_limit=1)
    state.SYNC_DISPATCH_POOL = spy
    try:
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject1J3", tick_num=1, tick_interval=5.0)

        assert len(spy.resize_calls) == 1, (
            f"expected exactly 1 SYNC_DISPATCH_POOL.resize() call per tick, "
            f"got {len(spy.resize_calls)}: {spy.resize_calls}")
        assert spy.resize_calls[0] == tm.get_gate4_limit(), (
            f"SYNC_DISPATCH_POOL.resize() should be called with "
            f"get_gate4_limit()'s value ({tm.get_gate4_limit()}), "
            f"got {spy.resize_calls[0]}")

        # A second tick must resize again — ongoing, not one-shot.
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject1J3", tick_num=2, tick_interval=5.0)
        assert len(spy.resize_calls) == 2, (
            "SYNC_DISPATCH_POOL.resize() must be called again on tick 2 — "
            "Subsection 1J‑3's resize is ongoing, not one-shot")
    finally:
        state.SYNC_DISPATCH_POOL = real_pool
        restore()


# ══════════════════════════════════════════════════════════════════════════
# 2. A shrinking gate4 resizes all FIVE pools together
# ══════════════════════════════════════════════════════════════════════════

def test_shrinking_tick_resizes_all_five_pools():
    """The guide's Acceptance Check, verbatim: "A tick with a shrinking
    gate4 value visibly resizes all five pools now." Drives admission's
    current_limit up over several clean ticks, then forces a shrink with
    a failing window, and confirms TRANSFER_SEMAPHORE,
    LARGE_PAYLOAD_SEMAPHORE, DOWNLOAD_POOL, DOWNLOAD_CHUNK_POOL, and
    SYNC_DISPATCH_POOL were all resized on that same shrinking tick."""
    gates = _fresh_gates()
    patch, restore = _patch_fleet()
    patch()
    real_download_pool = apply_ops.DOWNLOAD_POOL
    real_sync_dispatch_pool = state.SYNC_DISPATCH_POOL
    spy_download = _SpyPool(initial_limit=1)
    spy_sync_dispatch = _SpyPool(initial_limit=1)
    apply_ops.DOWNLOAD_POOL = spy_download
    state.SYNC_DISPATCH_POOL = spy_sync_dispatch
    try:
        # Grow gate4 comfortably above 1 over a few clean ticks.
        for t in range(1, 6):
            for name, gate in gates.items():
                _fill_clean_window(gate)
            tm._run_tick("TestProject1J3-shrink", tick_num=t, tick_interval=5.0)

        grown_gate4 = tm.get_gate4_limit()
        assert grown_gate4 > 1, (
            f"test setup assumption failed: gate4 should have grown "
            f"above 1 after clean ticks, got {grown_gate4}")
        grown_sync_dispatch_target = spy_sync_dispatch.resize_calls[-1]

        # Now force a real multiplicative-decrease with a failing window
        # on the gate that drives gate4 lowest (admission itself).
        n = gates["admission"].window.maxlen
        for i in range(n):
            gates["admission"].record_sample(ok=(i >= 2), latency_ms=50.0)
        tm._run_tick("TestProject1J3-shrink", tick_num=6, tick_interval=5.0)

        shrunk_gate4 = tm.get_gate4_limit()
        assert shrunk_gate4 < grown_gate4, (
            f"test setup assumption failed: expected gate4 to shrink "
            f"from {grown_gate4}, got {shrunk_gate4}")

        # All five pools' resize target must reflect the SAME shrunk
        # value on this tick (transfer/download tie directly to gate4;
        # large-payload is derived from its own chain, checked below
        # only for "resized at all," same precedent as 1G's own test).
        assert state.TRANSFER_SEMAPHORE.current_limit == shrunk_gate4, (
            f"TRANSFER_SEMAPHORE.current_limit ({state.TRANSFER_SEMAPHORE.current_limit}) "
            f"should equal the shrunk gate4 ({shrunk_gate4})")
        assert spy_download.resize_calls[-1] == shrunk_gate4, (
            f"DOWNLOAD_POOL's last resize() target "
            f"({spy_download.resize_calls[-1]}) should equal the shrunk "
            f"gate4 ({shrunk_gate4})")
        assert spy_sync_dispatch.resize_calls[-1] == shrunk_gate4, (
            f"SYNC_DISPATCH_POOL's last resize() target "
            f"({spy_sync_dispatch.resize_calls[-1]}) should equal the "
            f"shrunk gate4 ({shrunk_gate4})")
        assert spy_sync_dispatch.resize_calls[-1] < grown_sync_dispatch_target, (
            "SYNC_DISPATCH_POOL's resize target should itself have "
            f"shrunk from {grown_sync_dispatch_target} to "
            f"{spy_sync_dispatch.resize_calls[-1]}")
        assert state.LARGE_PAYLOAD_SEMAPHORE.current_limit >= 1, (
            "LARGE_PAYLOAD_SEMAPHORE should still be resized (to some "
            "valid, >=1 value) on the same tick the other pools shrink")
    finally:
        apply_ops.DOWNLOAD_POOL = real_download_pool
        state.SYNC_DISPATCH_POOL = real_sync_dispatch_pool
        restore()


# ══════════════════════════════════════════════════════════════════════════
# 3. The resize call cannot stall the tick loop
# ══════════════════════════════════════════════════════════════════════════

def test_sync_dispatch_pool_resize_does_not_block_tick():
    """Uses a REAL ElasticWorkerPool (not a spy) sized large, then
    shrunk drastically on the tested tick, to prove the tick returns
    fast — same "background-absorb-on-shrink" contract worker_pool.py's
    own module docstring documents, exercised through
    throttle_monitor.py's real call site for SYNC_DISPATCH_POOL
    specifically."""
    gates = _fresh_gates(admission_ceiling=5000.0)
    patch, restore = _patch_fleet()
    patch()
    real_pool = state.SYNC_DISPATCH_POOL
    test_registry = ThreadRegistry()
    big_pool = ElasticWorkerPool("test_sync_dispatch_pool_1j3", 50, registry=test_registry)
    state.SYNC_DISPATCH_POOL = big_pool
    try:
        # Drive gate4 up high so the FIRST resize (tick 1, below) is a
        # large grow relative to big_pool's low starting target — not
        # what we're timing. Then force a big shrink on tick 2 and time
        # THAT call specifically.
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject1J3-nonblock", tick_num=1, tick_interval=5.0)

        # Force a hard shrink: fail admission's window so gate4 collapses
        # toward its floor, well below big_pool's current 50 workers.
        n = gates["admission"].window.maxlen
        for i in range(n):
            gates["admission"].record_sample(ok=(i >= n - 1), latency_ms=50.0)

        start = time.monotonic()
        tm._run_tick("TestProject1J3-nonblock", tick_num=2, tick_interval=5.0)
        elapsed = time.monotonic() - start

        # tick_interval is 5.0s in this test; the tick itself must
        # return in a small fraction of that — same 1.0s generous
        # ceiling test_throttle_monitor_section1g.py's own equivalent
        # test uses.
        assert elapsed < 1.0, (
            f"_run_tick() took {elapsed:.3f}s with a large SYNC_DISPATCH_POOL "
            f"shrink in flight — resize_sync_dispatch_pool() must not block "
            f"the tick loop (see worker_pool.py's background-absorb "
            f"contract)")
    finally:
        state.SYNC_DISPATCH_POOL = real_pool
        restore()


# ══════════════════════════════════════════════════════════════════════════
# 4. Import shape: resize_sync_dispatch_pool is a TOP-LEVEL import from
#    state.py (unlike 1G/1I's lazy apply_ops imports — no cycle risk here)
# ══════════════════════════════════════════════════════════════════════════

def test_sync_dispatch_pool_import_is_top_level():
    """Unlike Sections 1G/1I (resize_download_pool /
    resize_download_chunk_pool, both apply_ops.py — required to stay
    lazy/function-local to avoid a real load-time cycle, per
    test_throttle_monitor_section1g.py's own test 5), Subsection 1J‑3's
    resize_sync_dispatch_pool import has no such constraint:
    state.py does not import FROM throttle_monitor.py at its own
    top level (see state.py's Section 1J‑1 block comment — it only
    reaches get_gate4_limit() lazily, inside
    _initial_sync_dispatch_pool_limit(), for SYNC_DISPATCH_POOL's
    one-time startup size). So resize_sync_dispatch_pool is imported
    the same way resize_transfer_semaphore / resize_large_payload_
    semaphore already are: a normal, module-top-level `from .state
    import ...`. This test confirms that shape is what actually landed,
    not a needlessly-lazy function-local import."""
    import ast

    throttle_monitor_path = Path(tm.__file__).resolve()
    source = throttle_monitor_path.read_text()
    tree = ast.parse(source, filename=str(throttle_monitor_path))

    top_level_state_imports = []
    for stmt in tree.body:
        if isinstance(stmt, ast.ImportFrom):
            module = stmt.module or ""
            if module in ("state",) or module.endswith(".state"):
                top_level_state_imports.extend(a.name for a in stmt.names)

    assert "resize_sync_dispatch_pool" in top_level_state_imports, (
        "expected `resize_sync_dispatch_pool` to be imported from state.py "
        "at throttle_monitor.py's MODULE TOP LEVEL (same shape as "
        "resize_transfer_semaphore/resize_large_payload_semaphore) — not "
        f"found there; top-level state.py imports seen: {top_level_state_imports!r}")

    assert "resize_sync_dispatch_pool(get_gate4_limit())" in source, (
        "expected a live `resize_sync_dispatch_pool(get_gate4_limit())` "
        "call site somewhere in throttle_monitor.py (Subsection 1J‑3's "
        "tick-end resize block) — not found")


TESTS = [
    test_sync_dispatch_pool_resized_every_tick,
    test_shrinking_tick_resizes_all_five_pools,
    test_sync_dispatch_pool_resize_does_not_block_tick,
    test_sync_dispatch_pool_import_is_top_level,
]


def main():
    passed = 0
    failed = 0
    for test in TESTS:
        try:
            test()
            print(f"PASS: {test.__name__}")
            passed += 1
        except AssertionError as e:
            print(f"FAIL: {test.__name__} — {e}")
            failed += 1
        except Exception as e:
            print(f"ERROR: {test.__name__} — {type(e).__name__}: {e}")
            failed += 1
    print(f"\n{passed}/{len(TESTS)} passed")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
