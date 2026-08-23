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
  * The project does now act on a Gate's evaluate() output. Calibrating
    real Gate objects (calibration.py) and feeding them observational
    samples (state.py's extended _adjust_velocity) happens via
    state.initialize_local_gates() — called from throttle_monitor.py's
    start_monitor(), which threads.py:81 calls unconditionally on every
    server start. Resizing TRANSFER_SEMAPHORE from a gate's derived value
    is throttle_monitor.py's job (Section 4), and it runs every tick once
    the monitor is started, which is by default.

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
import time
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


# ══════════════════════════════════════════════════════════════════════════
# Section 5B (v25.5B, superseded below by 5B‑ii) — Units Correctness &
# Lane Derivation
# ══════════════════════════════════════════════════════════════════════════
# Companion: MPSAS_Section5_RootCause_Developer_Guide.docx, Section 5B.
#
# 5B.1 root cause: throttle_monitor.py's _run_tick() used to build
# local_limits = [admission.evaluate(), bandwidth.evaluate(), disk_io.evaluate()]
# and take min(local_limits) as if all three were the same kind of number.
# admission.evaluate() is a COUNT ("how many workers can run"); bandwidth
# and disk_io.evaluate() are RATES (Mbps and MB/s respectively). The old
# min() of a count and two rates only ever "worked" by numeric coincidence
# — change the link speed and the coincidence stops holding, because
# nothing was actually computing a lane count from bandwidth or disk_io.
# That units fix (converting every RATE to a lane COUNT before it enters
# a min()) is still correct and is UNCHANGED below.
#
# admission is deliberately EXCLUDED from any rate->lane conversion
# (5B.5/5F caution #108): its raw evaluate() output is already a lane
# count, not a rate. Callers must gate on the resource name and skip
# conversion for admission — see throttle_monitor.py's _run_tick().
_BYTES_PER_MIB = 1024 * 1024

# Unit tags accepted by rate_to_bytes_per_sec() below. Kept as an explicit
# whitelist (rather than accepting an arbitrary string) so a typo'd unit
# fails loudly with a ValueError instead of silently producing a wrong
# byte rate.
RATE_UNIT_MBPS        = "mbps"          # megabits/sec (bandwidth gate — Mb/s)
RATE_UNIT_MB_PER_SEC  = "mb_per_sec"    # megabytes/sec (disk_io gate — MB/s)
_VALID_RATE_UNITS = (RATE_UNIT_MBPS, RATE_UNIT_MB_PER_SEC)


def rate_to_bytes_per_sec(rate_value: float, unit: str) -> float:
    """Unit conversion ONLY — the part of the old rate_to_lanes() that is
    still needed by every 5B‑ii call site (a Gate's evaluate() reading, or
    BASELINE_MBPS_LARGE, is a rate in Mbps/MB-per-sec; bdp_lanes() below
    wants bytes/sec). Kept as its own function so it can be unit-tested
    and reused independently of the lane-count math.

    `rate_value` — Mbps for bandwidth-shaped readings, MB/s for disk_io/
        large-payload-shaped readings. Must match `unit`.
    `unit` — RATE_UNIT_MBPS ("mbps" — matches calibration.py's bandwidth
        samples: blob_mb*8/elapsed) or RATE_UNIT_MB_PER_SEC ("mb_per_sec"
        — matches calibration.py's disk/large-payload samples:
        test_mb/elapsed). Both calibration computations treat "MB" as
        1024*1024 bytes (os.urandom(mb*1024*1024)) — this function uses
        the SAME byte definition so a value derived here stays internally
        consistent with the numbers that fed it.

    Returns a non-negative float bytes/sec. Never raises for a bad
    `rate_value` (a live sensor reading must never crash a monitor tick)
    — logs and returns 0.0 instead. Only a genuinely-wrong `unit` string
    (a programming error, not a runtime condition) raises ValueError.
    """
    if unit not in _VALID_RATE_UNITS:
        raise ValueError(f"rate_to_bytes_per_sec: unknown unit {unit!r} — "
                          f"must be one of {_VALID_RATE_UNITS}. This is a "
                          f"caller bug (a typo'd unit string), not a "
                          f"runtime condition — fix the call site rather "
                          f"than adding a silent fallback here.")
    if rate_value is None or rate_value < 0:
        log.warning(f"[Gate] rate_to_bytes_per_sec: non-negative rate_value "
                    f"expected, got {rate_value!r} (unit={unit}) — "
                    f"returning 0.0 bytes/sec")
        return 0.0
    if unit == RATE_UNIT_MBPS:
        # Megabits/sec -> bytes/sec: divide by 8 bits/byte, "mega" binary
        # (1024*1024) to match calibration.py's own blob_mb*8/elapsed
        # computation, not the decimal 1e6 SI mega.
        return (rate_value * _BYTES_PER_MIB) / 8.0
    return rate_value * _BYTES_PER_MIB  # RATE_UNIT_MB_PER_SEC


# ══════════════════════════════════════════════════════════════════════════
# Section 5B‑ii (v25.5B‑ii) — Dynamic BDP-Based Lane Derivation
# (regression fix for 5B — REPLACES rate_to_lanes() / target_seconds_per_chunk())
# ══════════════════════════════════════════════════════════════════════════
# Companion: MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx.
#
# What was actually broken in 5B: rate_to_lanes() derived a lane count from
# CHUNK_SIZE (fixed 10MB) and target_seconds_per_chunk() (a fixed ~70% of
# a gate's static latency_threshold_ms, ~3.5s) — both HAND-PICKED, neither
# a live measurement. A device needed >= ~22.9 Mbps of real bandwidth just
# to clear 1.0 lane; below that (a normal upload speed for most real
# connections) the formula floored TRANSFER_SEMAPHORE at 1 permit no
# matter how large the admission ceiling was, and a device stuck at 1
# permit can't generate completions fast enough to fill the AIMD window
# that would otherwise let it climb back up — a self-reinforcing cold
# start with no built-in exit.
#
# Root-cause fix (5B‑ii.2): derive the lane count from the standard
# Bandwidth-Delay Product / Little's Law formula instead —
#
#     lanes_needed = observed_throughput_bytes_per_sec
#                    * observed_completion_seconds
#                    / bytes_per_chunk
#
# — using only quantities already measured live elsewhere in this
# codebase: the gate's own evaluate() rate reading (bandwidth Gate,
# BASELINE_MBPS_LARGE's rolling value, or disk_io Gate), and that same
# gate's own rolling p95 latency (already computed every tick inside
# evaluate(), now exposed via Gate.current_p95_latency_seconds() below).
# No hand-picked time budget is left anywhere in this formula — it is
# reality, by construction, every tick.
def bdp_lanes(throughput_bytes_per_sec: float, p95_latency_seconds: float,
              bytes_per_chunk: int) -> float:
    """5B‑ii.2.2 — THE root-cause fix, and the ONE function every current
    and future pool must call (never a second hand-copied formula — that
    duplication is how the original 5B bug reached both TRANSFER_SEMAPHORE
    and LARGE_PAYLOAD_SEMAPHORE at once). Bandwidth-Delay Product lane
    count. Replaces rate_to_lanes() + config.target_seconds_per_chunk(),
    both removed.

    `throughput_bytes_per_sec` — a live rate reading already converted to
        bytes/sec via rate_to_bytes_per_sec() above. Never a hand-picked
        constant.
    `p95_latency_seconds` — the SAME gate's own live rolling p95 latency,
        in seconds — see Gate.current_p95_latency_seconds(). This is what
        replaces target_seconds_per_chunk() entirely: there is no more
        hand-picked time budget anywhere in this formula.
    `bytes_per_chunk` — config.CHUNK_SIZE, unchanged. Real transfers keep
        moving in 10 MB chunks; only the lane-count math stops assuming a
        10 MB chunk must finish in a fixed 3.5s.

    Returns a non-negative float lane count — "how many chunks have to be
    in flight at once, given how fast data actually moves right now and
    how long a chunk actually takes to finish right now, to keep that
    throughput saturated." Never raises for a bad/missing live reading
    (mirrors rate_to_lanes()'s old contract) — logs and returns 0.0
    instead, which min()'s correctly to "no lanes available from this
    resource right now."
    """
    if throughput_bytes_per_sec is None or throughput_bytes_per_sec <= 0:
        log.warning(f"[Gate] bdp_lanes: non-positive "
                    f"throughput_bytes_per_sec={throughput_bytes_per_sec!r} "
                    f"— returning 0.0 lanes")
        return 0.0
    if p95_latency_seconds is None or p95_latency_seconds <= 0:
        log.warning(f"[Gate] bdp_lanes: non-positive p95_latency_seconds="
                    f"{p95_latency_seconds!r} — returning 0.0 lanes (no "
                    f"live rolling p95 yet and no calibration bootstrap "
                    f"seed available; see Gate.seed_bootstrap())")
        return 0.0
    if not bytes_per_chunk or bytes_per_chunk <= 0:
        log.warning(f"[Gate] bdp_lanes: non-positive bytes_per_chunk="
                    f"{bytes_per_chunk!r} — returning 0.0 lanes")
        return 0.0

    lanes = (throughput_bytes_per_sec * p95_latency_seconds) / bytes_per_chunk
    log.debug(f"[Gate] bdp_lanes: throughput_bytes_per_sec="
              f"{throughput_bytes_per_sec:.1f} p95_latency_seconds="
              f"{p95_latency_seconds:.3f} bytes_per_chunk={bytes_per_chunk} "
              f"-> lanes={lanes:.3f}")
    return max(0.0, lanes)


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
                 latency_threshold_ms=5000.0, ewma_alpha=0.15):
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
        # ── 5B‑ii additions ──────────────────────────────────────────────
        # Rolling p95 latency (ms), refreshed every evaluate() call once
        # the window is full — this is the "readable attribute" 5B‑ii.2.1
        # asks for so bdp_lanes() call sites (throttle_monitor.py) can
        # read a gate's own live rolling p95 without recomputing
        # _percentile() a second time. None until the window fills once.
        self.p95_latency_ms = None
        # Calibration-seeded bootstrap values (5B‑ii.2.4 — cold-start
        # fix). Set once via seed_bootstrap(), normally called by
        # calibration.py right after startup calibration, before the
        # monitor loop starts. Used by current_p95_latency_seconds() only
        # until self.window accumulates enough real samples; control then
        # hands over to the live rolling p95 automatically.
        self.bootstrap_p95_latency_seconds = None
        # ── 6A additions ─────────────────────────────────────────────────
        # Continuously-blending EWMA estimator (replaces the previous
        # all-or-nothing 20-sample quota gate on trust — 6A.1/6A.2). This
        # closes the failure mode where a gate that never fills its window
        # (e.g. only 4 record_sample() calls in ~19 minutes on real
        # reference hardware) reports the stale calibration bootstrap
        # value forever, with zero partial credit for the real samples it
        # did receive. See current_p95_latency_seconds() below for the
        # blend and 6A.3 for why it is guaranteed to converge.
        self.ewma_p95_seconds = None       # live EWMA estimate, updated every record_sample()
        self.ewma_alpha = ewma_alpha       # smoothing factor, default 0.15 (see 6A.3) —
                                            # a fixed, hand-picked constant shared across all
                                            # devices (same status as TCP's alpha=1/8), NOT a
                                            # per-device calibration value. Do not derive this
                                            # from calibration.
        self.samples_seen = 0              # total record_sample() calls ever, NOT bounded by
                                            # window maxlen — this is what lets seed_weight keep
                                            # decaying even while the windowed p95 above never
                                            # completes a full window.
        # ── 6B addition ──────────────────────────────────────────────────
        # Wall-clock (monotonic) timestamp of the most recent record_sample()
        # call, regardless of ok/failure. throttle_monitor.py's scheduled
        # keepalive probe (6B.3) reads this to decide whether a Gate has
        # "genuinely gone quiet" long enough to warrant firing a synthetic
        # probe — a floor on staleness, not a recurring tax on bandwidth.
        # None until the first sample ever arrives.
        self.last_sample_monotonic = None
        # ── 7B addition ─────────────────────────────────────────────────
        # Whether THIS gate's most recent evaluate() call took the
        # decrease branch (failures>=2 or p95>latency_threshold_ms —
        # guide 2.5, unchanged condition). Read via in_decrease_state()
        # below. Starts False: a freshly-constructed gate has not yet
        # evaluated anything, so it has nothing to veto with.
        self._last_evaluate_was_decrease = False
        log.debug(f"[Gate:{self.name}] constructed floor={floor:.3f} "
                  f"safety_ceiling={safety_ceiling:.3f} window_size={window_size} "
                  f"latency_threshold_ms={latency_threshold_ms} "
                  f"ewma_alpha={ewma_alpha}")

    def seed_bootstrap(self, p95_latency_seconds: float) -> None:
        """5B‑ii.2.4 — cold-start bootstrap. A rolling window needs samples
        before it means anything, and (pre-5B‑ii) a device floored at 1
        lane couldn't generate samples fast enough to fill one. Closed the
        same way TCP slow-start does: seed the very first
        p95_latency_seconds reading from calibration.py's own one-time
        startup measurement (already computed, already logged — see
        "[Calibration] DONE ...") instead of leaving the gate at 0/None.
        Once record_sample() fills the rolling window (the existing
        window-size threshold, unchanged), control hands over from this
        seed to the live rolling window automatically — see
        current_p95_latency_seconds() below.

        Silently ignores a non-positive/missing value rather than seeding
        a nonsensical seed (e.g. calibration couldn't reach Drive this
        run) — current_p95_latency_seconds() then correctly reports "no
        reading yet" via None, same as before this method existed.
        """
        if p95_latency_seconds is None or p95_latency_seconds <= 0:
            log.debug(f"[Gate:{self.name}] seed_bootstrap: no usable "
                      f"p95_latency_seconds ({p95_latency_seconds!r}) — "
                      f"leaving bootstrap unset")
            return
        self.bootstrap_p95_latency_seconds = float(p95_latency_seconds)
        log.info(f"[Gate:{self.name}] bootstrap seeded: "
                 f"p95_latency_seconds={self.bootstrap_p95_latency_seconds:.3f} "
                 f"(5B‑ii cold-start fix — used until the rolling window "
                 f"fills)")

    def current_p95_latency_seconds(self):
        """5B‑ii.2.1's `observed_completion_seconds` input for bdp_lanes().

        6A rewrite — geometrically-blended estimate: the calibration
        bootstrap seed's influence decays as (1 - ewma_alpha) **
        samples_seen — never a cliff, always converging, well-defined at
        every sample count from 0 onward. Matches the Jacobson-Karels
        SRTT convergence guarantee (6A.3).

        This replaces the previous all-or-nothing behavior (100% trust
        in the rolling window at exactly window.maxlen samples, 100%
        trust in the stale bootstrap at anything less, including 19/20)
        — that discontinuous handover is exactly what let the bandwidth
        Gate report a frozen 6.063s bootstrap value for 226 consecutive
        ticks on the reference-hardware run, because it only ever saw 4
        real samples across the whole session and never filled the
        window.

        Callers should always go through this method rather than reading
        self.p95_latency_ms, self.ewma_p95_seconds, or
        self.bootstrap_p95_latency_seconds directly, so the blend is
        applied consistently everywhere bdp_lanes() is called from.
        """
        if self.window and len(self.window) == self.window.maxlen:
            # Full window available — use the exact rolling percentile, the
            # highest-fidelity reading there is. Unchanged from 5B-ii.
            return self.p95_latency_ms / 1000.0 if self.p95_latency_ms else self.ewma_p95_seconds

        if self.ewma_p95_seconds is None:
            # No real samples at all yet — bootstrap only (unchanged fallback).
            return self.bootstrap_p95_latency_seconds

        if self.bootstrap_p95_latency_seconds is None:
            # No bootstrap available (calibration couldn't reach Drive this
            # run) — the live EWMA is all we have, use it directly.
            return self.ewma_p95_seconds

        seed_weight = (1.0 - self.ewma_alpha) ** self.samples_seen
        blended = seed_weight * self.bootstrap_p95_latency_seconds \
                  + (1.0 - seed_weight) * self.ewma_p95_seconds
        log.debug(f"[Gate:{self.name}] blended p95: seed_weight={seed_weight:.4f} "
                  f"bootstrap={self.bootstrap_p95_latency_seconds:.3f}s "
                  f"ewma={self.ewma_p95_seconds:.3f}s -> blended={blended:.3f}s")
        return blended

    def record_sample(self, ok: bool, latency_ms: float) -> None:
        """Record one chunk's outcome into the windowed history (guide 2.5).
        Called once per observed unit of work for this gate — the caller
        decides what "ok"/"latency_ms" mean for its sensor (e.g. a
        bandwidth gate records a chunk transfer's success/duration; the
        admission gate records a headroom-check's pass/fail and sample
        time — see state.py's _adjust_velocity extension).

        6A: in addition to the existing windowed history above, every
        single call — regardless of window fullness — also updates the
        live EWMA estimate unconditionally. This is the "blend
        continuously, never gate on a quota" fix (6A.2): the windowed
        p95 above still requires a full window before evaluate()'s AIMD
        logic trusts it (unchanged), but current_p95_latency_seconds()
        no longer has to wait for that — it reads this EWMA instead.
        """
        self.window.append((bool(ok), float(latency_ms)))
        self.samples_seen += 1
        self.last_sample_monotonic = time.monotonic()  # 6B: staleness floor for the keepalive probe
        sample_seconds = latency_ms / 1000.0
        if self.ewma_p95_seconds is None:
            self.ewma_p95_seconds = sample_seconds          # first-ever sample seeds the EWMA directly
        else:
            self.ewma_p95_seconds += self.ewma_alpha * (sample_seconds - self.ewma_p95_seconds)
        log.debug(f"[Gate:{self.name}] record_sample(ok={ok}, "
                  f"latency_ms={latency_ms:.1f}) — window {len(self.window)}/"
                  f"{self.window.maxlen}, "
                  f"ewma_p95_seconds={self.ewma_p95_seconds:.3f} (n={self.samples_seen})")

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
        # 5B‑ii.2.1: expose this tick's rolling p95 as a readable
        # attribute (ms) BEFORE the decrease/increase branch below, so
        # bdp_lanes() call sites always see the freshest reading via
        # current_p95_latency_seconds() regardless of which branch fires.
        self.p95_latency_ms = p95

        # Decrease needs TWO corroborating signals in the window — anti-thrash rule.
        if failures >= 2 or p95 > self.latency_threshold_ms:
            self.current_limit = max(self.floor, self.current_limit * self.decrease_factor)
            self._cooldown_remaining = self.cooldown_ticks
            self._last_evaluate_was_decrease = True   # 7B: in_decrease_state() reads this
            log.warning(f"[Gate:{self.name}] DECREASE -> {self.current_limit:.3f} "
                        f"(failures={failures}, p95={p95:.1f}ms, "
                        f"threshold={self.latency_threshold_ms:.1f}ms)")
            return self.current_limit

        # Clean window: additive increase, RELATIVE step (hardware-portable).
        proposed = self.current_limit * (1 + self.increase_step_pct)
        self.current_limit = min(self.safety_ceiling, proposed)
        self._last_evaluate_was_decrease = False   # 7B: this tick's window was clean
        log.debug(f"[Gate:{self.name}] evaluate: clean window "
                  f"(failures={failures}, p95={p95:.1f}ms) -> "
                  f"{self.current_limit:.3f} (ceiling={self.safety_ceiling:.3f})")
        return self.current_limit

    def in_decrease_state(self) -> bool:
        """7B: one-line accessor exposing whether THIS gate's most recent
        evaluate() call took the decrease branch (failures>=2 or p95 over
        latency_threshold_ms — guide 2.5's existing anti-thrash condition,
        unchanged and not recomputed here).

        Deliberately reports the OUTCOME of the last evaluate() call,
        not a fresh recomputation over self.window — evaluate() already
        ran this tick (guide 2.5's evaluate()-every-gate-every-tick
        contract, unchanged since 7A) by the time throttle_monitor.py's
        _derive_small_pool_target() calls this, so re-deriving the same
        condition a second time here would just be reading the same
        window twice. During a cooldown or not-enough-data hold
        (evaluate()'s early returns, which do not touch this flag), the
        gate keeps reporting whatever its last real decision was — a
        gate that just decreased and is now holding in cooldown should
        still veto, since the trouble that caused the decrease has not
        yet been shown to have cleared.
        """
        return self._last_evaluate_was_decrease
