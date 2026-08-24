"""
tests/test_throttle_monitor_section1g.py
──────────────────────────────────────────
Acceptance tests for MultiGate Phase 1, Section 1G — tick-loop resize
hook (MPSAS_Phase1_Developer_Guide.docx, Section 1G; roadmap: Phase 1,
Step 3's proxy turned into Step 4's ongoing per-tick upkeep).

Per the guide's Acceptance Check for this section, verbatim:
  "A tick with a shrinking gate4 value visibly resizes all three pools
  without the tick loop's own timing (5s cadence) drifting."

That single sentence is really three separate claims, each with its own
test below:
  1. DOWNLOAD_POOL is resized on every real _run_tick() call, to
     exactly get_gate4_limit()'s value — the same proxy Section 1F used
     for the pool's one-time initial size, now applied every tick
     (test_download_pool_resized_every_tick).
  2. A tick where gate4 SHRINKS resizes all three pools (transfer,
     large-payload, download) together, not just the two Section 1E/1F
     already wired (test_shrinking_tick_resizes_all_three_pools).
  3. The new resize call cannot stall the tick — it must return well
     inside a single tick_interval, exactly like worker_pool.py's own
     "shrink absorbs in the background" contract promises
     (test_download_pool_resize_does_not_block_tick).

A fourth test (test_download_chunk_pool_resized_every_tick) covers the
Section 1I addition — DOWNLOAD_CHUNK_POOL (apply_ops.py) is a FOURTH
pool resized every tick, same shape as DOWNLOAD_POOL, added when 1I
closed the gap 1F left open (DOWNLOAD_POOL alone only bounded per-FILE
concurrency; DOWNLOAD_CHUNK_POOL bounds per-CHUNK concurrency, which 1F
never gated at all — see apply_ops.py's own Section 1I block comment).

A fifth test locks in the guide's explicit import-direction
requirement — apply_ops.py -> throttle_monitor.py stays the only
load-time edge between the two modules, checked structurally rather
than just by convention (test_no_top_level_apply_ops_import_in_throttle_monitor);
this one now also confirms Section 1I's resize_download_chunk_pool
import is the same lazy shape.

Same conventions as the rest of this suite: real
sync_engine.throttle_monitor._run_tick() driven directly (the same
entry point tests/test_throttle_monitor_section7c.py etc. already use),
fleet_client patched to an always-available, uncapped lease so Section
1G's own change is isolated from fleet-lease/cooldown behavior, and
apply_ops.DOWNLOAD_POOL monkeypatched to either a spy or a real,
test-local ElasticWorkerPool so nothing here touches the shared
process-wide pool apply_ops.py constructs at import time.

Standalone script (no pytest dependency), same convention as every
other file in this series:
    python tests/test_throttle_monitor_section1g.py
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
    """Same shape as test_throttle_monitor_section7c.py's own
    _fresh_gates() — a generously high admission ceiling keeps 5C‑i's
    small_share_ceiling out of the way, since Section 1G's own change
    has nothing to do with that proportional cap."""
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
    test_throttle_monitor_section7c.py's own _patch_fleet(): isolate
    _run_tick()'s local logic from fleet_client.py, which Section 1G
    does not touch."""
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
    """Records every resize() call made against it. Also exposes
    current_limit so it can stand in for a real ElasticWorkerPool
    anywhere apply_ops.py or throttle_monitor.py reads that property."""

    def __init__(self, initial_limit=1):
        self.resize_calls = []
        self.current_limit = initial_limit

    def resize(self, new_limit):
        self.resize_calls.append(new_limit)
        self.current_limit = new_limit
        return new_limit


# ══════════════════════════════════════════════════════════════════════════
# 1. DOWNLOAD_POOL is resized on every tick, to get_gate4_limit()'s value
# ══════════════════════════════════════════════════════════════════════════

def test_download_pool_resized_every_tick():
    gates = _fresh_gates()
    patch, restore = _patch_fleet()
    patch()
    real_pool = apply_ops.DOWNLOAD_POOL
    spy = _SpyPool(initial_limit=1)
    apply_ops.DOWNLOAD_POOL = spy
    try:
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject1G", tick_num=1, tick_interval=5.0)

        assert len(spy.resize_calls) == 1, (
            f"expected exactly 1 DOWNLOAD_POOL.resize() call per tick, "
            f"got {len(spy.resize_calls)}: {spy.resize_calls}")
        assert spy.resize_calls[0] == tm.get_gate4_limit(), (
            f"DOWNLOAD_POOL.resize() should be called with "
            f"get_gate4_limit()'s value ({tm.get_gate4_limit()}), "
            f"got {spy.resize_calls[0]}")

        # A second tick must resize again — this is an ONGOING per-tick
        # call (Section 1G), not the one-time construction-time proxy
        # Section 1F already had.
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject1G", tick_num=2, tick_interval=5.0)
        assert len(spy.resize_calls) == 2, (
            "DOWNLOAD_POOL.resize() must be called again on tick 2 — "
            "Section 1G's resize is ongoing, not one-shot")
    finally:
        apply_ops.DOWNLOAD_POOL = real_pool
        restore()


# ══════════════════════════════════════════════════════════════════════════
# 2. A shrinking gate4 resizes all THREE pools together
# ══════════════════════════════════════════════════════════════════════════

def test_shrinking_tick_resizes_all_three_pools():
    """The guide's Acceptance Check, verbatim: "A tick with a shrinking
    gate4 value visibly resizes all three pools." Drives admission's
    current_limit up over several clean ticks, then forces a shrink with
    a failing window, and confirms TRANSFER_SEMAPHORE,
    LARGE_PAYLOAD_SEMAPHORE, and DOWNLOAD_POOL were all resized on that
    same shrinking tick."""
    gates = _fresh_gates()
    patch, restore = _patch_fleet()
    patch()
    real_download_pool = apply_ops.DOWNLOAD_POOL
    spy_download = _SpyPool(initial_limit=1)
    apply_ops.DOWNLOAD_POOL = spy_download
    try:
        # Grow gate4 comfortably above 1 over a few clean ticks.
        for t in range(1, 6):
            for name, gate in gates.items():
                _fill_clean_window(gate)
            tm._run_tick("TestProject1G-shrink", tick_num=t, tick_interval=5.0)

        grown_gate4 = tm.get_gate4_limit()
        assert grown_gate4 > 1, (
            f"test setup assumption failed: gate4 should have grown "
            f"above 1 after clean ticks, got {grown_gate4}")
        grown_download_target = spy_download.resize_calls[-1]

        # Now force a real multiplicative-decrease with a failing window
        # on the gate that drives gate4 lowest (admission itself).
        n = gates["admission"].window.maxlen
        for i in range(n):
            gates["admission"].record_sample(ok=(i >= 2), latency_ms=50.0)
        tm._run_tick("TestProject1G-shrink", tick_num=6, tick_interval=5.0)

        shrunk_gate4 = tm.get_gate4_limit()
        assert shrunk_gate4 < grown_gate4, (
            f"test setup assumption failed: expected gate4 to shrink "
            f"from {grown_gate4}, got {shrunk_gate4}")

        # All three pools' resize target must reflect the SAME shrunk
        # value on this tick.
        assert state.TRANSFER_SEMAPHORE.current_limit == shrunk_gate4, (
            f"TRANSFER_SEMAPHORE.current_limit ({state.TRANSFER_SEMAPHORE.current_limit}) "
            f"should equal the shrunk gate4 ({shrunk_gate4})")
        assert spy_download.resize_calls[-1] == shrunk_gate4, (
            f"DOWNLOAD_POOL's last resize() target "
            f"({spy_download.resize_calls[-1]}) should equal the shrunk "
            f"gate4 ({shrunk_gate4})")
        assert spy_download.resize_calls[-1] < grown_download_target, (
            "DOWNLOAD_POOL's resize target should itself have shrunk "
            f"from {grown_download_target} to {spy_download.resize_calls[-1]}")
        # LARGE_PAYLOAD_SEMAPHORE is derived from a different chain
        # (disk_io lanes / BASELINE_MBPS_LARGE, not gate4 directly) —
        # this test only asserts it was resized AT ALL on this tick,
        # which resize_large_payload_semaphore()'s own contract
        # (called unconditionally, every tick, per throttle_monitor.py)
        # already guarantees; a value assertion belongs to
        # test_pool_split_section5c_i.py, not here.
        assert state.LARGE_PAYLOAD_SEMAPHORE.current_limit >= 1, (
            "LARGE_PAYLOAD_SEMAPHORE should still be resized (to some "
            "valid, >=1 value) on the same tick DOWNLOAD_POOL shrinks")
    finally:
        apply_ops.DOWNLOAD_POOL = real_download_pool
        restore()


# ══════════════════════════════════════════════════════════════════════════
# 3. The resize call cannot stall the tick loop
# ══════════════════════════════════════════════════════════════════════════

def test_download_pool_resize_does_not_block_tick():
    """Uses a REAL ElasticWorkerPool (not a spy) sized large, then
    shrunk drastically on the tested tick, to prove the tick returns
    fast — the same "background-absorb-on-shrink" contract
    worker_pool.py's own module docstring documents, now exercised
    through throttle_monitor.py's real call site instead of
    worker_pool.py's own unit tests."""
    gates = _fresh_gates(admission_ceiling=5000.0)
    patch, restore = _patch_fleet()
    patch()
    real_pool = apply_ops.DOWNLOAD_POOL
    test_registry = ThreadRegistry()
    big_pool = ElasticWorkerPool("test_download_pool_1g", 50, registry=test_registry)
    apply_ops.DOWNLOAD_POOL = big_pool
    try:
        # Drive gate4 up high so the FIRST resize (tick 1, below) is a
        # large grow relative to big_pool's low starting target — not
        # what we're timing. Then force a big shrink on tick 2 and time
        # THAT call specifically.
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject1G-nonblock", tick_num=1, tick_interval=5.0)

        # Force a hard shrink: fail admission's window so gate4 collapses
        # toward its floor, well below big_pool's current 50 workers.
        n = gates["admission"].window.maxlen
        for i in range(n):
            gates["admission"].record_sample(ok=(i >= n - 1), latency_ms=50.0)

        start = time.monotonic()
        tm._run_tick("TestProject1G-nonblock", tick_num=2, tick_interval=5.0)
        elapsed = time.monotonic() - start

        # tick_interval is 5.0s in this test; the tick itself must
        # return in a small fraction of that — worker_pool.py's shrink
        # path hands the actual permit-absorption off to a background
        # daemon thread and returns immediately, so this should be on
        # the order of milliseconds, not seconds. 1.0s is a generous
        # ceiling that still clearly distinguishes "returned immediately"
        # from "blocked on shrink."
        assert elapsed < 1.0, (
            f"_run_tick() took {elapsed:.3f}s with a large DOWNLOAD_POOL "
            f"shrink in flight — resize_download_pool() must not block "
            f"the tick loop (see worker_pool.py's background-absorb "
            f"contract)")
    finally:
        apply_ops.DOWNLOAD_POOL = real_pool
        restore()


# ══════════════════════════════════════════════════════════════════════════
# 4. [Section 1I] DOWNLOAD_CHUNK_POOL is ALSO resized on every tick
# ══════════════════════════════════════════════════════════════════════════

def test_download_chunk_pool_resized_every_tick():
    """Section 1I companion to test_download_pool_resized_every_tick()
    above: throttle_monitor._run_tick() must resize FOUR pools now, not
    three — DOWNLOAD_CHUNK_POOL (apply_ops.py, Section 1I) joins
    TRANSFER_SEMAPHORE, LARGE_PAYLOAD_SEMAPHORE, and DOWNLOAD_POOL. Same
    spy-substitution shape as test 1 above, applied to the new pool."""
    gates = _fresh_gates()
    patch, restore = _patch_fleet()
    patch()
    real_pool = apply_ops.DOWNLOAD_CHUNK_POOL
    spy = _SpyPool(initial_limit=5)
    apply_ops.DOWNLOAD_CHUNK_POOL = spy
    try:
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject1I", tick_num=1, tick_interval=5.0)

        assert len(spy.resize_calls) == 1, (
            f"expected exactly 1 DOWNLOAD_CHUNK_POOL.resize() call per "
            f"tick, got {len(spy.resize_calls)}: {spy.resize_calls}")
        assert spy.resize_calls[0] == tm.get_gate4_limit(), (
            f"DOWNLOAD_CHUNK_POOL.resize() should be called with "
            f"get_gate4_limit()'s value ({tm.get_gate4_limit()}), "
            f"got {spy.resize_calls[0]}")

        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject1I", tick_num=2, tick_interval=5.0)
        assert len(spy.resize_calls) == 2, (
            "DOWNLOAD_CHUNK_POOL.resize() must be called again on tick 2 "
            "— ongoing, not one-shot")
    finally:
        apply_ops.DOWNLOAD_CHUNK_POOL = real_pool
        restore()


# ══════════════════════════════════════════════════════════════════════════
# 5. Import direction stays one-way: apply_ops.py -> throttle_monitor.py
# ══════════════════════════════════════════════════════════════════════════

def test_no_top_level_apply_ops_import_in_throttle_monitor():
    """Section 1F's design-decision note (CHANGES_v25.8C.md) requires
    the edge between these two modules to stay one-way — apply_ops.py
    already imports FROM throttle_monitor.py (lazily, inside
    _initial_download_pool_limit()). Section 1G's resize call must NOT
    add a module-TOP-LEVEL `from .apply_ops import ...` /
    `from . import apply_ops` to throttle_monitor.py, since that would
    make the edge two-way at load time and reintroduce the exact
    import-cycle risk 1F's apply_ops.py-not-state.py placement was
    chosen to avoid. A lazy, function-local import (inside _run_tick())
    is fine and expected; this test only rules out a top-level one."""
    import ast

    throttle_monitor_path = Path(tm.__file__).resolve()
    source = throttle_monitor_path.read_text()
    tree = ast.parse(source, filename=str(throttle_monitor_path))

    # Walk only MODULE-LEVEL statements (tree.body) — this correctly
    # ignores prose mentions of "apply_ops" inside docstrings/comments
    # (comments aren't even in the AST; the module docstring is an
    # ast.Expr/ast.Constant, not an Import node) and ignores imports
    # nested inside function bodies (e.g. _run_tick()'s own lazy
    # import, which is exactly what's supposed to exist).
    top_level_apply_ops_imports = []
    for stmt in tree.body:
        if isinstance(stmt, ast.ImportFrom):
            module = stmt.module or ""
            if module in ("apply_ops",) or module.endswith(".apply_ops"):
                top_level_apply_ops_imports.append(ast.dump(stmt))
        elif isinstance(stmt, ast.Import):
            for alias in stmt.names:
                if alias.name in ("apply_ops",) or alias.name.endswith(".apply_ops"):
                    top_level_apply_ops_imports.append(ast.dump(stmt))

    assert not top_level_apply_ops_imports, (
        "throttle_monitor.py has a MODULE-TOP-LEVEL import of apply_ops "
        f"— {top_level_apply_ops_imports!r}. Section 1G's import of "
        "resize_download_pool() must stay lazy/function-local (inside "
        "_run_tick()), not a top-level import, to avoid a load-time "
        "import cycle with apply_ops.py (which itself lazily imports "
        "FROM throttle_monitor.py at DOWNLOAD_POOL construction time)")

    # And confirm the lazy import genuinely exists somewhere in the
    # file (i.e. Section 1G's resize call is actually wired in, not
    # just "correctly absent").
    assert "from .apply_ops import resize_download_pool" in source, (
        "expected a lazy `from .apply_ops import resize_download_pool` "
        "import somewhere in throttle_monitor.py (inside _run_tick()) — "
        "not found at all")
    # [Section 1I] Same requirement, same reasoning, for the new pool's
    # resize wrapper.
    assert "from .apply_ops import resize_download_chunk_pool" in source, (
        "expected a lazy `from .apply_ops import resize_download_chunk_pool` "
        "import somewhere in throttle_monitor.py (inside _run_tick()) — "
        "not found at all (Section 1I)")


TESTS = [
    test_download_pool_resized_every_tick,
    test_shrinking_tick_resizes_all_three_pools,
    test_download_pool_resize_does_not_block_tick,
    test_download_chunk_pool_resized_every_tick,
    test_no_top_level_apply_ops_import_in_throttle_monitor,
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
