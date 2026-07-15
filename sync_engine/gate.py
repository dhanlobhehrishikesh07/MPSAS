"""
sync_engine.gate
───────────────────
Layer L0 — Foundation. Sections 1-2 of MPSAS_Dynamic_MultiGate_Developer_Guide.docx
("Design Principles & Gate Contract", "Per-Device Gates & Calibration").

This module defines the VOCABULARY, CONTRACT, and — as of Section 2 — the
actual windowed AIMD math for the dynamic multi-gate admission system that
will replace the single static DYNAMIC_MAX_LANES constant
(sync_engine/config.py):

  * GateSpec / GATE_TABLE describe the five gates (name, sensor, type, cadence)
    exactly as agreed in the guide's Section 1 table — this is the shared
    reference every later section points back to.
  * The Gate class implements the full contract (guide 2.2/2.5): the
    constructor, record_sample(), and evaluate() are all real now. This is
    "unit test AIMD math in isolation (mock sensors)" — guide Table 17,
    rollout step 2 — see tests/test_gate_section2.py.
  * Nothing in the project *acts on* a Gate's evaluate() output yet.
    Calibrating real Gate objects (calibration.py, new in Section 2) and
    feeding them observational samples (state.py's extended
    _adjust_velocity) is opt-in and inert until something calls
    state.initialize_local_gates() — which nothing does by default in this
    release. Actually resizing TRANSFER_SEMAPHORE from a gate's derived
    value is Section 4's job (throttle_monitor.py), not Section 2's.

Per the L0 layering rule (MODULARIZATION.md), this module has no internal
MPSAS dependencies — stdlib + debug_logger only — so every other layer may
safely import it.

── Design principles this contract must not violate (guide 1.2) ───────────
  - No performance ceiling picked by hand — a gate's increase is capped only
    by its own safety_ceiling (a physical/derived limit), never a tuned
    constant like the old min(16, ...).
  - One safety ceiling per gate, derived from physical facts (Section 2.3),
    never from tuning.
  - One floor per gate, derived from that device's own calibration
    (Section 2.4), never a global constant.
  - All AIMD steps are relative to the device's own calibrated baseline,
    never an absolute number.
  - Decisions are windowed, never single-sample.
  - Local gates are fleet-blind by design (Section 3 is the only layer that
    knows about shared Firebase/Drive quota).
  - Asymmetric by design: decrease is the safe/fast direction, increase is
    the cautious/slow direction. Do not invert this in any future change.

CAUTION — do not add a hand-picked ceiling (guide, Section 1 caution box):
if a gate climbs too high in testing, fix it with a tighter safety-ceiling
formula (1.2, 2.3) or a stricter window rule (2.5) — never an arbitrary cap.
Arbitrary caps are exactly what this upgrade removes.

CAUTION — the most common way this design gets quietly broken (guide,
Section 2 caution box): reacting to the latest sample only, instead of the
windowed multi-signal check in evaluate() below, is the #1 way a hand-rolled
adaptive system ends up worse than the static config it replaced. Flagged
twice in design review — do not reintroduce it during a future refactor.
"""
import collections
from typing import NamedTuple

import debug_logger as log


def _percentile(values, pct: float) -> float:
    """Nearest-rank percentile of a non-empty sequence of numbers.

    Guide 2.5 calls `percentile([...], 95)` without defining the function —
    this is Section 2's implementation of it. Nearest-rank (not
    interpolated) is used deliberately: it's simple, deterministic, and
    matches what a developer reading "p95" would expect without pulling in
    a stats dependency for one line of math.
    """
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    # Nearest-rank: index = ceil(pct/100 * N) - 1, clamped into range.
    idx = max(0, min(len(ordered) - 1,
                      -(-(len(ordered) * pct) // 100) - 1))  # ceil via -(-a//b)
    return ordered[int(idx)]


class GateSpec(NamedTuple):
    """Static metadata for one gate in the chain (guide, Section 1 table).
    This describes *what a gate is*, not its live numbers — see Gate below
    for the runtime object."""
    index: int
    name: str            # matches an entry in config.GATE_NAMES
    sensor: str           # what it reads
    kind: str             # "aimd_soft" | "authoritative_hard" | "derived"
    cadence: str          # when it runs


# The five gates, in evaluation order (guide 1.4 "five gates, one derived",
# 1.5 "ordering rule"). Gate 0 gates everything else; Gates 1-2 run in
# parallel once Gate 0 passes; Gate 3 is authoritative, checked per API call
# rather than AIMD-estimated; Gate 4 is always derived, never independently
# set — it is min(gate0, gate1, gate2, gate3, fleet_lease).
GATE_TABLE = (
    GateSpec(0, "admission",   "CPU %, RAM %",
             "aimd_soft", "every monitor tick"),
    GateSpec(1, "bandwidth",   "achieved MB/s (measured, not rated)",
             "aimd_soft", "every monitor tick"),
    GateSpec(2, "disk_io",     "achieved read/write MB/s, queue depth",
             "aimd_soft", "every monitor tick"),
    GateSpec(3, "api_quota",   "Drive/Firebase response headers, 429/503",
             "authoritative_hard", "every API call"),
    GateSpec(4, "concurrency", "derived = min(gate0, gate1, gate2, gate3, fleet_lease)",
             "derived", "every monitor tick"),
)

_AIMD_SOFT_GATE_NAMES = {spec.name for spec in GATE_TABLE if spec.kind == "aimd_soft"}


class Gate:
    """Runtime object for one local, fleet-blind AIMD gate (0, 1, or 2).

    Contract per guide 2.2: every local gate implements this exact
    interface so the AIMD math is written and unit-tested once (here) and
    reused three times (calibration.py constructs one Gate per admission/
    bandwidth/disk_io). Gate 3 (authoritative) and Gate 4 (derived) do not
    use this class — Gate 3 is a hard per-call quota check (Section 3), and
    Gate 4 is just min() of the others plus the fleet lease (Section 3/4),
    neither of which is a windowed-AIMD soft gate.

    floor and safety_ceiling are NOT hand-picked by this module. Callers
    (calibration.py) must supply device-calibrated values (floor, guide
    2.4) and physically-derived values (safety_ceiling, guide 2.3).
    current_limit always starts at floor — "never start optimistic"
    (guide 2.4).

    latency_threshold_ms: guide 2.5's evaluate() reads
    `self.latency_threshold_ms` but the guide's 2.2 constructor snippet
    never defines it — an omission in the source document. This
    implementation adds it as an explicit constructor parameter (default
    5000ms) rather than silently guessing a magic number inline, so the
    value is visible, overridable per-gate by calibration.py, and easy to
    grep for. Flagged here for whoever reviews this against the guide next.
    """

    def __init__(self, name, floor, safety_ceiling, window_size=20,
                 increase_step_pct=0.05, decrease_factor=0.5, cooldown_ticks=3,
                 latency_threshold_ms=5000.0):
        if name not in _AIMD_SOFT_GATE_NAMES:
            log.warning(f"[Gate] '{name}' is not one of the local AIMD gate "
                        f"names in gate.GATE_TABLE — check for a typo before "
                        f"wiring this gate into the monitor loop (Section 4).")
        if floor > safety_ceiling:
            # Defensive guard, not part of the guide's pseudocode: a
            # miscalibrated device (bad sensor read, etc.) must not silently
            # produce an inverted [floor, ceiling] range that would make
            # every future evaluate() call nonsensical.
            log.warning(f"[Gate:{name}] floor ({floor}) > safety_ceiling "
                        f"({safety_ceiling}) at construction — clamping "
                        f"ceiling up to floor. This usually means "
                        f"calibration ran under abnormal conditions; check "
                        f"the calibration log for this device.")
            safety_ceiling = floor
        self.name = name
        self.floor = floor                    # calibrated per device, guide 2.4
        self.safety_ceiling = safety_ceiling   # physical limit, guide 2.3
        self.current_limit = floor             # start conservative, climb up
        self.window = collections.deque(maxlen=window_size)
        self.increase_step_pct = increase_step_pct
        self.decrease_factor = decrease_factor
        self.cooldown_ticks = cooldown_ticks
        self.latency_threshold_ms = latency_threshold_ms
        self._cooldown_remaining = 0
        log.debug(f"[Gate:{self.name}] constructed floor={floor:.3f} "
                  f"safety_ceiling={safety_ceiling:.3f} window_size={window_size} "
                  f"latency_threshold_ms={latency_threshold_ms}")

    def record_sample(self, ok: bool, latency_ms: float) -> None:
        """Record one chunk's outcome into the windowed history (guide 2.5).
        Called once per observed unit of work for this gate — the caller
        decides what "ok"/"latency_ms" mean for its sensor (e.g. a
        bandwidth gate records a chunk transfer's success/duration; the
        admission gate records a headroom-check's pass/fail and sample
        time — see state.py's _adjust_velocity extension).
        """
        self.window.append((bool(ok), float(latency_ms)))
        log.debug(f"[Gate:{self.name}] record_sample(ok={ok}, "
                  f"latency_ms={latency_ms:.1f}) — window {len(self.window)}/"
                  f"{self.window.maxlen}")

    def evaluate(self) -> float:
        """Called once per monitor tick. Returns current_limit, updated if
        warranted. Always stays within [floor, safety_ceiling].

        Implements guide 2.5 exactly:
          - Cooldown after a decrease holds current_limit steady for
            cooldown_ticks calls (anti-thrash).
          - Not enough data yet (window not full) holds steady.
          - Decrease needs TWO corroborating signals (>=2 failures, or p95
            latency over threshold) — never a single bad sample.
          - Otherwise: additive increase, relative to current_limit (so the
            same code is hardware-portable — guide 1.2/2.4).
        """
        if self._cooldown_remaining > 0:
            self._cooldown_remaining -= 1
            log.debug(f"[Gate:{self.name}] evaluate: in cooldown "
                      f"({self._cooldown_remaining} tick(s) left) — holding "
                      f"at {self.current_limit:.3f}")
            return self.current_limit

        if len(self.window) < self.window.maxlen:
            log.debug(f"[Gate:{self.name}] evaluate: window not full yet "
                      f"({len(self.window)}/{self.window.maxlen}) — holding "
                      f"at {self.current_limit:.3f}")
            return self.current_limit

        failures = sum(1 for ok, _ in self.window if not ok)
        p95 = _percentile([lat for _, lat in self.window], 95)

        # Decrease needs TWO corroborating signals in the window — anti-thrash rule.
        if failures >= 2 or p95 > self.latency_threshold_ms:
            self.current_limit = max(self.floor, self.current_limit * self.decrease_factor)
            self._cooldown_remaining = self.cooldown_ticks
            log.warning(f"[Gate:{self.name}] DECREASE -> {self.current_limit:.3f} "
                        f"(failures={failures}, p95={p95:.1f}ms, "
                        f"threshold={self.latency_threshold_ms:.1f}ms)")
            return self.current_limit

        # Clean window: additive increase, RELATIVE step (hardware-portable).
        proposed = self.current_limit * (1 + self.increase_step_pct)
        self.current_limit = min(self.safety_ceiling, proposed)
        log.debug(f"[Gate:{self.name}] evaluate: clean window "
                  f"(failures={failures}, p95={p95:.1f}ms) -> "
                  f"{self.current_limit:.3f} (ceiling={self.safety_ceiling:.3f})")
        return self.current_limit
