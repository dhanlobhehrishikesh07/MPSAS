"""
core/models.py

Plain-data containers shared between the log parser and the GUI.
Nothing in this file talks to Tkinter, files, or regex -- it's pure data.
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional


# The five canonical gates the MultiGate developer reference documents.
# The parser does NOT hard-code that only these appear -- any gate name
# found in the log ("[Gate:whatever]") is tracked automatically. This
# list is only used for default ordering / layout in the GUI.
KNOWN_GATE_ORDER = ["admission", "bandwidth", "disk_io", "api_quota", "concurrency"]


@dataclass
class GateSnapshot:
    """The state of a single AIMD gate at one point in time."""
    name: str
    current_limit: Optional[float] = None
    floor: Optional[float] = None
    safety_ceiling: Optional[float] = None
    window_size: Optional[int] = None
    window_filled: int = 0
    latency_threshold_ms: Optional[float] = None
    ewma_alpha: Optional[float] = None
    p95_latency_ms: Optional[float] = None
    ewma_p95_seconds: Optional[float] = None
    bootstrap_p95_seconds: Optional[float] = None
    blended_p95_seconds: Optional[float] = None
    samples_seen: int = 0
    failures_in_window: int = 0
    last_action: Optional[str] = None       # "increase" | "decrease" | "hold"
    cooldown_active: bool = False
    last_event_ts: Optional[float] = None

    def utilisation(self) -> Optional[float]:
        """current_limit as a fraction of safety_ceiling, 0..1."""
        if self.current_limit is None or not self.safety_ceiling:
            return None
        try:
            return max(0.0, min(1.0, self.current_limit / self.safety_ceiling))
        except ZeroDivisionError:
            return None


@dataclass
class ChunkSample:
    """One record_sample() event -- one 'droplet' moving through a gate's pipe."""
    ts: float
    gate: str
    ok: bool
    latency_ms: float


@dataclass
class TickFrame:
    """
    Everything known at the close of one ThrottleMonitor tick.
    This is the fundamental animation frame the GUI steps through.
    """
    tick: int = 0
    ts: float = 0.0
    duration_s: Optional[float] = None

    fph: float = 0.0
    avg_chunks_per_file: float = 0.0
    mbps: float = 0.0
    baseline_mode: Optional[str] = None      # "files" | "mbps"

    local_derived: Optional[float] = None
    requested: Optional[int] = None
    granted: Optional[int] = None
    gate4: Optional[int] = None
    cooldown_active: bool = False

    admission_ceiling: Optional[float] = None
    small_share_ceiling: Optional[int] = None
    large_share_ceiling: Optional[int] = None
    large_target: Optional[int] = None

    disk_io_lanes: Optional[float] = None
    bdp_lanes: Optional[float] = None

    headroom_probe: bool = False             # this tick got the 7C headroom bump
    fleet_cooldown_hold: bool = False

    # gate name -> snapshot of that gate AT THE CLOSE of this tick
    gates: Dict[str, GateSnapshot] = field(default_factory=dict)

    # chunk-level samples that arrived during this tick (for droplet animation)
    samples: List[ChunkSample] = field(default_factory=list)

    # any WARNING-level events that fired during this tick
    warnings: List[str] = field(default_factory=list)
    decreases: List[str] = field(default_factory=list)


@dataclass
class LogEvent:
    """A single significant, classified line from the log (for the event console)."""
    ts: float
    ts_str: str
    level: str
    kind: str            # short machine tag, e.g. "decrease", "tick", "warning"
    gate: Optional[str]
    message: str


@dataclass
class ParsedRun:
    """The complete result of parsing one server_debug.log."""
    source_path: str = ""
    role_label: str = ""          # "sender" / "receiver" / free text, inferred or user-set
    total_lines: int = 0
    parsed_lines: int = 0
    start_ts: Optional[float] = None
    end_ts: Optional[float] = None

    calibration: Dict[str, Dict[str, float]] = field(default_factory=dict)
    calibration_raw: Dict[str, float] = field(default_factory=dict)
    baseline_files_per_hour: Optional[float] = None
    baseline_mbps_large: Optional[float] = None

    ticks: List[TickFrame] = field(default_factory=list)
    events: List[LogEvent] = field(default_factory=list)

    gate_names: List[str] = field(default_factory=list)

    def duration_s(self) -> float:
        if self.start_ts is None or self.end_ts is None:
            return 0.0
        return self.end_ts - self.start_ts
