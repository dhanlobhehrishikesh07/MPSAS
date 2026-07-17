"""
tests/test_throttle_monitor_section7c.py
──────────────────────────────────────────
Unit tests for Section 7C — Exploratory Headroom Probe (anti-endogeneity).

Covers MPSAS_Section7_Split_Developer_Guide.docx, 7C.2/7C.4. 7C is
"optional but recommended" polish (guide, Deliverable — 7C) layered on
top of 7A+7B inside _run_tick(); it does not touch gate.py,
_derive_small_pool_target(), or LARGE_PAYLOAD_SEMAPHORE's derivation.
No regressions expected in any prior suite, including
test_throttle_monitor_section7a.py and test_throttle_monitor_section7b.py
— those are re-run separately, unmodified, to confirm that bar.

This file adds the tests specific to 7C's own change:

    1. The probe does not fire on a tick that isn't a multiple of
       SMALL_POOL_PROBE_INTERVAL_TICKS.
    2. The probe fires on a scheduled tick and (at least) doubles gate4
       for that tick's resize, bounded by SMALL_POOL_PROBE_MAX_ABS.
    3. The probe never exceeds 5C‑i's small_share_ceiling, even when
       double the current gate4 would.
    4. The probe does not fire while fleet cooldown is active (guide
       7C.2's pseudocode reuses the exact `cooldown_active` signal step 1
       already computes — no new one).
    5. The probe is a single-tick trial, not a persisted increase: the
       NEXT tick's local_derived is re-derived fresh from
       _derive_small_pool_target() and is unaffected by the previous
       tick's probe (admission's own current_limit is what it would have
       been anyway — the probe never touches any gate's current_limit).
    6. If the probed concurrency tick is followed by real trouble
       (failures), the existing multiplicative-decrease (guide 2.5)
       fires on the very next evaluate() exactly as it would for
       organic traffic — the probe has no special protection.
    7. A gate4 already at (or above) small_share_ceiling produces a
       no-op probe (implementation's own judgment call, documented in
       throttle_monitor.py) rather than a same-tick decrease.

Standalone script (no pytest dependency), same convention as every other
file in this series:
    python tests/test_throttle_monitor_section7c.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.config import (                                        # noqa: E402
    SMALL_POOL_PROBE_INTERVAL_TICKS, SMALL_POOL_PROBE_MAX_ABS,
    SMALL_POOL_PROBE_MULTIPLIER,
)
from sync_engine.gate import Gate                                       # noqa: E402
import sync_engine.state as state                                       # noqa: E402
import sync_engine.throttle_monitor as tm                               # noqa: E402
import sync_engine.fleet_client as fleet_client                         # noqa: E402


def _fresh_gates(window_size=5, admission_ceiling=64.0):
    """Same shape as 7A/7B's own _fresh_gates(). admission's
    safety_ceiling is set generously high so small_share_ceiling (5C‑i)
    doesn't itself become the binding constraint on ordinary probe
    assertions — tests that specifically want the ceiling to bind set it
    explicitly."""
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


def _fill_failing_window(gate, latency_ms=50.0):
    n = gate.window.maxlen
    for i in range(n):
        gate.record_sample(ok=(i >= 2), latency_ms=latency_ms)


def _patch_fleet(uncapped=True):
    """Returns (patch, restore) — patch() installs an always-available,
    uncapped fleet lease (same scoping precedent as 7A/7B's own end-to-
    end tests: prove the local logic in isolation from fleet_client.py,
    which Section 7 does not touch). restore() puts the originals back."""
    originals = dict(
        cooldown=fleet_client.is_global_cooldown_active,
        lease=fleet_client.try_lease,
        refill=fleet_client.apply_token_refill,
        heartbeat=fleet_client.write_heartbeat,
        reclaim=fleet_client.reclaim_stale_leases,
    )

    def patch(cooldown_active=False):
        fleet_client.is_global_cooldown_active = lambda p: cooldown_active
        fleet_client.try_lease = (
            (lambda p, requested: requested) if uncapped
            else (lambda p, requested: requested)
        )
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


# ══════════════════════════════════════════════════════════════════════════
# 1-3. Probe scheduling, magnitude, and hard caps — via the real
#      _run_tick(), since the probe logic lives inline there (guide
#      7C.2), not in a standalone helper.
# ══════════════════════════════════════════════════════════════════════════

def test_probe_does_not_fire_off_schedule():
    gates = _fresh_gates()
    patch, restore = _patch_fleet()
    patch(cooldown_active=False)
    try:
        # Drive admission's current_limit up via clean ticks WITHOUT ever
        # landing on a SMALL_POOL_PROBE_INTERVAL_TICKS multiple, then
        # confirm gate4 == int(admission.current_limit) exactly (no
        # doubling applied).
        assert SMALL_POOL_PROBE_INTERVAL_TICKS > 1, "test assumes tick 1 is off-schedule"
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject7C", tick_num=1, tick_interval=5.0)

        expected = int(gates["admission"].current_limit)
        assert tm.get_gate4_limit() == expected, (
            f"gate4 ({tm.get_gate4_limit()}) should equal admission's own "
            f"current_limit ({expected}) on an off-schedule tick — no probe"
        )
    finally:
        restore()


def test_probe_fires_on_schedule_and_at_least_doubles_gate4():
    gates = _fresh_gates(admission_ceiling=1000.0)  # keep small_share_ceiling out of the way
    patch, restore = _patch_fleet()
    patch(cooldown_active=False)
    try:
        # Drive admission up over several clean ticks so gate4 is
        # comfortably above 1 and doubling is meaningfully observable,
        # landing the LAST tick exactly on the probe schedule.
        pre_probe_tick = SMALL_POOL_PROBE_INTERVAL_TICKS - 1
        for t in range(1, pre_probe_tick + 1):
            for name, gate in gates.items():
                _fill_clean_window(gate)
            tm._run_tick("TestProject7C", tick_num=t, tick_interval=5.0)

        gate4_before_probe = tm.get_gate4_limit()

        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject7C", tick_num=SMALL_POOL_PROBE_INTERVAL_TICKS,
                     tick_interval=5.0)

        gate4_probed = tm.get_gate4_limit()
        # The tick's own organic admission climb also contributes, so
        # the probe's floor is doubling whatever gate4 would have been
        # WITHOUT the probe — assert it's at least as large as double
        # the pre-probe-tick value (organic growth only ever adds, never
        # subtracts, from that bound in this clean-run scenario).
        assert gate4_probed >= gate4_before_probe * SMALL_POOL_PROBE_MULTIPLIER, (
            f"probe tick's gate4 ({gate4_probed}) should be at least "
            f"{SMALL_POOL_PROBE_MULTIPLIER}x the pre-probe value "
            f"({gate4_before_probe})"
        )
    finally:
        restore()


def test_probe_never_exceeds_max_abs_cap():
    gates = _fresh_gates(admission_ceiling=1000.0)  # ceiling not the binding constraint here
    # Comfortably below MAX_ABS so a single tick's organic additive-
    # increase growth (5%) stays below MAX_ABS too — this isolates the
    # probe's own multiplier as the thing that would exceed the cap
    # (20 * 2 = 40 > 32) without conflating it with organic growth
    # separately exceeding MAX_ABS on its own.
    gates["admission"].current_limit = 20.0
    patch, restore = _patch_fleet()
    patch(cooldown_active=False)
    try:
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject7C", tick_num=SMALL_POOL_PROBE_INTERVAL_TICKS,
                     tick_interval=5.0)

        assert tm.get_gate4_limit() <= SMALL_POOL_PROBE_MAX_ABS, (
            f"probed gate4 ({tm.get_gate4_limit()}) exceeded "
            f"SMALL_POOL_PROBE_MAX_ABS ({SMALL_POOL_PROBE_MAX_ABS})"
        )
    finally:
        restore()


def test_probe_never_exceeds_small_share_ceiling():
    # Low admission ceiling -> small_share_ceiling is the binding
    # constraint well below SMALL_POOL_PROBE_MAX_ABS.
    gates = _fresh_gates(admission_ceiling=8.0)
    gates["admission"].current_limit = 6.0
    patch, restore = _patch_fleet()
    patch(cooldown_active=False)
    try:
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject7C", tick_num=SMALL_POOL_PROBE_INTERVAL_TICKS,
                     tick_interval=5.0)

        # small_share_ceiling = admission_ceiling - large_share_ceiling
        # (5C‑i, LARGE_PAYLOAD_POOL_RESERVE_PCT default 0.25) = 8 - 2 = 6.
        # Doubling 6 (or whatever gate4 organically reached) would exceed
        # that — confirm the probe respects it as the hard wall.
        admission_ceiling = gates["admission"].safety_ceiling
        from sync_engine.config import LARGE_PAYLOAD_POOL_RESERVE_PCT
        large_share_ceiling = max(1, int(admission_ceiling * LARGE_PAYLOAD_POOL_RESERVE_PCT))
        small_share_ceiling = max(1, int(admission_ceiling) - large_share_ceiling)

        assert tm.get_gate4_limit() <= small_share_ceiling, (
            f"probed gate4 ({tm.get_gate4_limit()}) exceeded 5C‑i's "
            f"small_share_ceiling ({small_share_ceiling}) — the proportional "
            f"cap must remain the hard wall, never bypassed by a probe"
        )
    finally:
        restore()


# ══════════════════════════════════════════════════════════════════════════
# 4. No probe during fleet cooldown
# ══════════════════════════════════════════════════════════════════════════

def test_probe_does_not_fire_during_fleet_cooldown():
    gates = _fresh_gates(admission_ceiling=1000.0)
    patch, restore = _patch_fleet()
    patch(cooldown_active=False)
    try:
        pre_probe_tick = SMALL_POOL_PROBE_INTERVAL_TICKS - 1
        for t in range(1, pre_probe_tick + 1):
            for name, gate in gates.items():
                _fill_clean_window(gate)
            tm._run_tick("TestProject7C", tick_num=t, tick_interval=5.0)
        gate4_before = tm.get_gate4_limit()

        # Now flip cooldown on for the scheduled probe tick.
        patch(cooldown_active=True)
        tm._run_tick("TestProject7C", tick_num=SMALL_POOL_PROBE_INTERVAL_TICKS,
                     tick_interval=5.0)

        assert tm.get_gate4_limit() == gate4_before, (
            "gate4 must hold steady (no probe, no organic climb) while "
            "fleet cooldown is active, even on a scheduled probe tick"
        )
    finally:
        restore()


# ══════════════════════════════════════════════════════════════════════════
# 5. Single-tick trial, not persisted
# ══════════════════════════════════════════════════════════════════════════

def test_probe_does_not_persist_to_next_tick():
    gates = _fresh_gates(admission_ceiling=1000.0)
    patch, restore = _patch_fleet()
    patch(cooldown_active=False)
    try:
        pre_probe_tick = SMALL_POOL_PROBE_INTERVAL_TICKS - 1
        for t in range(1, pre_probe_tick + 1):
            for name, gate in gates.items():
                _fill_clean_window(gate)
            tm._run_tick("TestProject7C", tick_num=t, tick_interval=5.0)

        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject7C", tick_num=SMALL_POOL_PROBE_INTERVAL_TICKS,
                     tick_interval=5.0)
        gate4_probed = tm.get_gate4_limit()
        admission_limit_after_probe_tick = gates["admission"].current_limit

        # Probe must not have touched admission's own current_limit — it
        # only affects what gets requested from the semaphore THAT tick.
        # The very next (off-schedule) tick's local_derived should equal
        # admission's organically-climbed current_limit, not the probed
        # (much larger) gate4 value from the previous tick.
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject7C", tick_num=SMALL_POOL_PROBE_INTERVAL_TICKS + 1,
                     tick_interval=5.0)

        gate4_next_tick = tm.get_gate4_limit()
        assert gate4_next_tick < gate4_probed, (
            f"probe's inflated gate4 ({gate4_probed}) leaked into the next "
            f"tick's result ({gate4_next_tick}) — the probe must be a "
            f"single-tick trial, not a persisted increase"
        )
        # It should track admission's own (much smaller, organically
        # climbed) current_limit instead.
        assert gate4_next_tick == int(gates["admission"].current_limit)
    finally:
        restore()


# ══════════════════════════════════════════════════════════════════════════
# 6. Real trouble after a probe still triggers the existing decrease path
# ══════════════════════════════════════════════════════════════════════════

def test_real_failure_after_probe_still_decreases_normally():
    gates = _fresh_gates(admission_ceiling=1000.0)
    patch, restore = _patch_fleet()
    patch(cooldown_active=False)
    try:
        pre_probe_tick = SMALL_POOL_PROBE_INTERVAL_TICKS - 1
        for t in range(1, pre_probe_tick + 1):
            for name, gate in gates.items():
                _fill_clean_window(gate)
            tm._run_tick("TestProject7C", tick_num=t, tick_interval=5.0)

        # Probe tick — clean, so it applies.
        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject7C", tick_num=SMALL_POOL_PROBE_INTERVAL_TICKS,
                     tick_interval=5.0)
        admission_limit_before_failure = gates["admission"].current_limit

        # Next tick: admission sees real trouble (>=2 failures in its
        # window) — the existing anti-thrash decrease (guide 2.5) must
        # fire exactly as it would for organic traffic; the probe gets
        # no special protection.
        _fill_failing_window(gates["admission"])
        _fill_clean_window(gates["bandwidth"])
        _fill_clean_window(gates["disk_io"])
        tm._run_tick("TestProject7C", tick_num=SMALL_POOL_PROBE_INTERVAL_TICKS + 1,
                     tick_interval=5.0)

        assert gates["admission"].current_limit < admission_limit_before_failure, (
            "admission's current_limit should have decreased after a "
            "failing window, regardless of the prior tick's probe"
        )
        assert gates["admission"].in_decrease_state() is True
    finally:
        restore()


# ══════════════════════════════════════════════════════════════════════════
# 7. Ceiling-bound gate4 -> no-op probe, not a same-tick decrease
#    (implementation's own documented judgment call)
# ══════════════════════════════════════════════════════════════════════════

def test_probe_is_a_noop_when_already_at_ceiling():
    gates = _fresh_gates(admission_ceiling=8.0)
    gates["admission"].current_limit = 6.0   # == small_share_ceiling for this ceiling
    patch, restore = _patch_fleet()
    patch(cooldown_active=False)
    try:
        for name, gate in gates.items():
            _fill_clean_window(gate)
        # Two consecutive ticks: first drives current_limit up to (or
        # past) the ceiling via organic clean-window growth, second is
        # the actual probe-schedule tick.
        tm._run_tick("TestProject7C", tick_num=1, tick_interval=5.0)
        gate4_pre = tm.get_gate4_limit()

        for name, gate in gates.items():
            _fill_clean_window(gate)
        tm._run_tick("TestProject7C", tick_num=SMALL_POOL_PROBE_INTERVAL_TICKS,
                     tick_interval=5.0)

        gate4_post = tm.get_gate4_limit()
        assert gate4_post >= gate4_pre, (
            "a ceiling-bound probe tick must never produce a same-tick "
            "DECREASE relative to the immediately preceding tick's value"
        )
    finally:
        restore()


if __name__ == "__main__":
    tests = [
        test_probe_does_not_fire_off_schedule,
        test_probe_fires_on_schedule_and_at_least_doubles_gate4,
        test_probe_never_exceeds_max_abs_cap,
        test_probe_never_exceeds_small_share_ceiling,
        test_probe_does_not_fire_during_fleet_cooldown,
        test_probe_does_not_persist_to_next_tick,
        test_real_failure_after_probe_still_decreases_normally,
        test_probe_is_a_noop_when_already_at_ceiling,
    ]
    failures = 0
    for t in tests:
        try:
            t()
            print(f"PASS  {t.__name__}")
        except AssertionError as e:
            failures += 1
            print(f"FAIL  {t.__name__}: {e}")
        except Exception as e:
            failures += 1
            print(f"ERROR {t.__name__}: {type(e).__name__}: {e}")

    print(f"\n{len(tests) - failures}/{len(tests)} passed")
    sys.exit(1 if failures else 0)
