"""
core/log_parser.py

Universal parser for MPSAS "server_debug.log" files (sender OR receiver --
the format is identical, only the numbers differ).

Design goal: NOTHING here is hard-coded to one specific run's numbers.
 - Gate names are discovered from the log itself ("[Gate:<name>] constructed ...").
 - Tick-summary fields are pulled generically via key=value scanning, so the
   parser survives minor wording/punctuation changes around them.
 - Any log that follows the
       "<ts> | <LEVEL>   | <logger> | <category> | <message>"
   line shape and uses the same handful of message prefixes documented in
   the MultiGate developer reference will parse correctly.

The parser streams the file line-by-line (it does NOT load 200+MB into
memory as text) and builds a compact ParsedRun: one TickFrame per
ThrottleMonitor tick, plus a capped list of notable LogEvents for the
on-screen console.
"""

from __future__ import annotations

import ast
import copy
import os
import re
import time
from collections import deque
from datetime import datetime
from typing import Callable, Dict, List, Optional

from .models import ChunkSample, GateSnapshot, LogEvent, ParsedRun, TickFrame

ProgressCB = Optional[Callable[[int, int], None]]  # (bytes_read, total_bytes)

# ---------------------------------------------------------------------------
# Line shape
# ---------------------------------------------------------------------------
RE_LINE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s*\|\s*"
    r"(?P<level>[A-Z]+)\s*\|\s*"
    r"(?P<logger>[^|]*)\|\s*"
    r"(?P<category>[^|]*)\|\s*"
    r"(?P<msg>.*)$"
)

# ---------------------------------------------------------------------------
# Message-body patterns (all optional / best-effort -- unmatched lines are
# simply ignored for structured purposes, though WARNING/ERROR lines are
# always kept for the event console even without a specific pattern match).
# ---------------------------------------------------------------------------
RE_GATE_CONSTRUCT = re.compile(
    r"\[Gate:(?P<gate>[\w.]+)\]\s+constructed\s+floor=(?P<floor>[\d.]+)\s+"
    r"safety_ceiling=(?P<ceiling>[\d.]+)\s+window_size=(?P<window_size>\d+)\s+"
    r"latency_threshold_ms=(?P<lat>[\d.]+)\s+ewma_alpha=(?P<alpha>[\d.]+)"
)
RE_GATE_BOOTSTRAP = re.compile(
    r"\[Gate:(?P<gate>[\w.]+)\]\s+bootstrap seeded:\s+p95_latency_seconds=(?P<p95>[\d.]+)"
)
RE_RECORD_SAMPLE = re.compile(
    r"\[Gate:(?P<gate>[\w.]+)\]\s+record_sample\(ok=(?P<ok>True|False),\s*"
    r"latency_ms=(?P<lat>[\d.]+)\).*?window\s+(?P<n>\d+)/(?P<maxlen>\d+),\s*"
    r"ewma_p95_seconds=(?P<ewma>[\d.]+)\s*\(n=(?P<seen>\d+)\)"
)
RE_EVAL_HOLD = re.compile(
    r"\[Gate:(?P<gate>[\w.]+)\]\s+evaluate:\s+window not full yet\s+"
    r"\((?P<n>\d+)/(?P<maxlen>\d+)\).*?holding at\s+(?P<limit>[\d.]+)"
)
RE_EVAL_INCREASE = re.compile(
    r"\[Gate:(?P<gate>[\w.]+)\]\s+evaluate:\s+clean window\s+"
    r"\(failures=(?P<failures>\d+),\s*p95=(?P<p95>[\d.]+)ms\)\s*->\s*"
    r"(?P<limit>[\d.]+)\s*\(ceiling=(?P<ceiling>[\d.]+)\)"
)
RE_DECREASE = re.compile(
    r"\[Gate:(?P<gate>[\w.]+)\]\s+DECREASE\s*->\s*(?P<limit>[\d.]+)\s*"
    r"\(failures=(?P<failures>\d+),\s*p95=(?P<p95>[\d.]+)ms,\s*threshold=(?P<threshold>[\d.]+)ms\)"
)
RE_INCREASE_GENERIC = re.compile(
    r"\[Gate:(?P<gate>[\w.]+)\]\s+INCREASE\s*->\s*(?P<limit>[\d.]+)"
)
RE_BLENDED = re.compile(
    r"\[Gate:(?P<gate>[\w.]+)\]\s+blended p95:.*?bootstrap=(?P<bootstrap>[\d.]+)s\s+"
    r"ewma=(?P<ewma>[\d.]+)s\s*->\s*blended=(?P<blended>[\d.]+)s"
)
RE_BDP = re.compile(
    r"\[Gate\]\s+bdp_lanes:\s+throughput_bytes_per_sec=(?P<tbps>[\d.]+)\s+"
    r"p95_latency_seconds=(?P<p95>[\d.]+)\s+bytes_per_chunk=(?P<bpc>\d+)\s*->\s*lanes=(?P<lanes>[\d.]+)"
)
RE_TICK_META = re.compile(r"\[ThrottleMonitor\]\s+tick\s+(?P<tick>\d+):\s*(?P<body>.*)$")
RE_TICK_DONE = re.compile(
    r"tick\s+(?P<tick>\d+)\s+done in\s+(?P<dur>[\d.]+)s\s*"
    r"\(fph=(?P<fph>[\d.]+)\s+avg_chunks/file=(?P<avgc>[\d.]+)\s+"
    r"mbps=(?P<mbps>[\d.]+)\s+baseline=(?P<baseline>\w+)\)"
)
RE_HEADROOM = re.compile(r"small-pool headroom probe:\s*(?P<frm>\d+)\s*->\s*(?P<to>\d+)")
RE_KEEPALIVE = re.compile(
    r"\[ThrottleMonitor\]\s+(?P<gate>[\w.]+)\s+Gate stale.*?keepalive probe\s*\((?P<size>[\w.]+)\)"
)
RE_FLEET_BREACH = re.compile(
    r"sustained throughput breach:\s*(?P<fph>[\d.]+)\s*files/hr\s*<\s*(?P<baseline>[\d.]+)\s*for\s*(?P<ticks>\d+)\s*ticks"
)
RE_FLEET_LEASE = re.compile(
    r"\[Fleet\]\s+lease\s+project=(?P<project>\S+)\s+requested=(?P<req>\d+)\s+"
    r"granted=(?P<gr>\d+)\s+pool_before=(?P<pb>\d+)\s+pool_after=(?P<pa>\d+)"
)
RE_WRITE_HEARTBEAT = re.compile(r"write_heartbeat\([^)]*\):\s*files_per_hour=(?P<fph>[\d.]+)")
RE_CALIBRATION_DONE = re.compile(
    r"\[Calibration\]\s+DONE in\s+(?P<dur>[\d.]+)s\s*\(taken_under_load=(?P<load>\w+)\)\s*(?P<body>.*)$"
)
RE_CALIBRATION_GATE = re.compile(
    r"(?P<gate>admission|bandwidth|disk_io)\s*:\s*floor=(?P<floor>[\d.]+)(?P<funit>[A-Za-z/%]*)\s*"
    r"ceiling=(?P<ceiling>[\d.]+)(?P<cunit>[A-Za-z/%]*)(?:\s+bootstrap_p95=(?P<p95>[\d.]+))?"
)
RE_BASELINE_LARGE = re.compile(r"baseline_mbps_large=(?P<val>[\d.]+)")
RE_GATE_NAMES = re.compile(r"GATE_NAMES\s*=\s*\((?P<body>[^)]*)\)")
RE_KV = re.compile(r"([a-zA-Z_][a-zA-Z0-9_]*)=(-?[\w.]+)")

TRUE_SET = {"true", "yes", "1"}


def _to_num(s: str):
    """Best-effort str -> int/float/bool, else leave as string."""
    if s is None:
        return None
    low = s.lower()
    if low == "true":
        return True
    if low == "false":
        return False
    try:
        if "." in s:
            return float(s)
        return int(s)
    except ValueError:
        return s


def _parse_ts(ts_str: str) -> float:
    return datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S").timestamp()


class _ParserState:
    """Mutable working state carried line-to-line while streaming the file."""

    def __init__(self):
        self.gates: Dict[str, GateSnapshot] = {}
        self.window_ok_history: Dict[str, deque] = {}   # gate -> deque[bool] maxlen=window_size
        self.pending_tick_meta: Dict[int, dict] = {}
        self.pending_samples: List[ChunkSample] = []
        self.pending_warnings: List[str] = []
        self.pending_decreases: List[str] = []
        self.pending_headroom = False
        self.last_tick_seen = 0

    def gate(self, name: str) -> GateSnapshot:
        if name not in self.gates:
            self.gates[name] = GateSnapshot(name=name)
            self.window_ok_history[name] = deque(maxlen=20)
        return self.gates[name]


def _handle_message(level: str, msg: str, ts: float, ts_str: str,
                     st: _ParserState, run: ParsedRun, event_cap: int) -> Optional[TickFrame]:
    """Update running state for one log message. Returns a completed TickFrame
    if this line closed out a tick, else None."""

    def keep_event(kind: str, gate: Optional[str] = None):
        if len(run.events) < event_cap:
            run.events.append(LogEvent(ts=ts, ts_str=ts_str, level=level, kind=kind,
                                        gate=gate, message=msg.strip()))

    # -- Gate construction / calibration seeding -----------------------
    m = RE_GATE_CONSTRUCT.search(msg)
    if m:
        g = st.gate(m.group("gate"))
        g.floor = float(m.group("floor"))
        g.safety_ceiling = float(m.group("ceiling"))
        g.window_size = int(m.group("window_size"))
        g.latency_threshold_ms = float(m.group("lat"))
        g.ewma_alpha = float(m.group("alpha"))
        g.current_limit = g.floor
        st.window_ok_history[g.name] = deque(maxlen=g.window_size)
        if g.name not in run.gate_names:
            run.gate_names.append(g.name)
        keep_event("gate_construct", g.name)
        return None

    m = RE_GATE_BOOTSTRAP.search(msg)
    if m:
        g = st.gate(m.group("gate"))
        g.bootstrap_p95_seconds = float(m.group("p95"))
        keep_event("gate_bootstrap", g.name)
        return None

    # -- Per-chunk samples (droplets) -----------------------------------
    m = RE_RECORD_SAMPLE.search(msg)
    if m:
        g = st.gate(m.group("gate"))
        ok = m.group("ok") == "True"
        lat = float(m.group("lat"))
        g.window_filled = min(int(m.group("n")), int(m.group("maxlen")))
        g.ewma_p95_seconds = float(m.group("ewma"))
        g.samples_seen = int(m.group("seen"))
        hist = st.window_ok_history.setdefault(g.name, deque(maxlen=g.window_size or 20))
        hist.append(ok)
        g.failures_in_window = sum(1 for x in hist if not x)
        st.pending_samples.append(ChunkSample(ts=ts, gate=g.name, ok=ok, latency_ms=lat))
        return None

    # -- Evaluate: hold (window not full) -------------------------------
    m = RE_EVAL_HOLD.search(msg)
    if m:
        g = st.gate(m.group("gate"))
        g.current_limit = float(m.group("limit"))
        g.window_filled = int(m.group("n"))
        g.last_action = "hold"
        g.last_event_ts = ts
        return None

    # -- Evaluate: increase (AIMD +5%, "clean window") -------------------
    m = RE_EVAL_INCREASE.search(msg)
    if m:
        g = st.gate(m.group("gate"))
        g.current_limit = float(m.group("limit"))
        g.p95_latency_ms = float(m.group("p95"))
        g.failures_in_window = int(m.group("failures"))
        g.safety_ceiling = float(m.group("ceiling"))
        g.last_action = "increase"
        g.cooldown_active = False
        g.last_event_ts = ts
        return None

    m = RE_INCREASE_GENERIC.search(msg)
    if m:
        g = st.gate(m.group("gate"))
        g.current_limit = float(m.group("limit"))
        g.last_action = "increase"
        g.cooldown_active = False
        g.last_event_ts = ts
        return None

    # -- Evaluate: decrease (AIMD x0.5) -----------------------------------
    m = RE_DECREASE.search(msg)
    if m:
        g = st.gate(m.group("gate"))
        g.current_limit = float(m.group("limit"))
        g.p95_latency_ms = float(m.group("p95"))
        g.failures_in_window = int(m.group("failures"))
        g.last_action = "decrease"
        g.cooldown_active = True
        g.last_event_ts = ts
        st.pending_decreases.append(msg.strip())
        keep_event("decrease", g.name)
        return None

    # -- Blended p95 (Section 6A bootstrap blend) -------------------------
    m = RE_BLENDED.search(msg)
    if m:
        g = st.gate(m.group("gate"))
        g.blended_p95_seconds = float(m.group("blended"))
        return None

    # -- bdp_lanes() ------------------------------------------------------
    m = RE_BDP.search(msg)
    if m:
        st.pending_tick_meta.setdefault(st.last_tick_seen + 1, {})["bdp_lanes"] = float(m.group("lanes"))
        return None

    # -- headroom probe -----------------------------------------------------
    if RE_HEADROOM.search(msg):
        st.pending_headroom = True
        keep_event("headroom_probe")
        return None

    # -- keepalive probe ------------------------------------------------
    m = RE_KEEPALIVE.search(msg)
    if m:
        keep_event("keepalive_probe", m.group("gate"))
        return None

    # -- fleet lease --------------------------------------------------------
    if RE_FLEET_LEASE.search(msg):
        keep_event("fleet_lease")
        return None

    # -- fleet fph heartbeat ------------------------------------------------
    m = RE_WRITE_HEARTBEAT.search(msg)
    if m:
        keep_event("fleet_heartbeat")
        return None

    # -- sustained throughput breach -----------------------------------
    m = RE_FLEET_BREACH.search(msg)
    if m:
        run.baseline_files_per_hour = float(m.group("baseline"))
        st.pending_warnings.append(msg.strip())
        keep_event("breach")
        return None

    # -- calibration summary ---------------------------------------------
    m = RE_CALIBRATION_DONE.search(msg)
    if m:
        body = m.group("body")
        for gm in RE_CALIBRATION_GATE.finditer(body):
            run.calibration[gm.group("gate")] = {
                "floor": float(gm.group("floor")),
                "ceiling": float(gm.group("ceiling")),
                "bootstrap_p95": float(gm.group("p95")) if gm.group("p95") else None,
            }
        bl = RE_BASELINE_LARGE.search(body)
        if bl:
            run.baseline_mbps_large = float(bl.group("val"))
        raw_idx = body.find("raw=")
        if raw_idx != -1:
            try:
                run.calibration_raw = ast.literal_eval(body[raw_idx + 4:].strip())
            except Exception:
                pass
        keep_event("calibration_done")
        return None

    # -- config: gate name vocabulary -----------------------------------
    m = RE_GATE_NAMES.search(msg)
    if m:
        names = re.findall(r"'([\w.]+)'", m.group("body"))
        for n in names:
            if n not in run.gate_names:
                run.gate_names.append(n)
        return None

    # -- tick meta line (local_derived / gate4 / ceilings / ...) ----------
    m = RE_TICK_META.search(msg)
    if m:
        tick_no = int(m.group("tick"))
        body = m.group("body")
        kv = {k: _to_num(v) for k, v in RE_KV.findall(body)}
        st.pending_tick_meta.setdefault(tick_no, {}).update(kv)
        st.last_tick_seen = max(st.last_tick_seen, tick_no)
        if kv.get("cooldown_active") is True:
            keep_event("fleet_cooldown_hold")
        return None

    # -- tick DONE line -> emit a TickFrame -------------------------------
    m = RE_TICK_DONE.search(msg)
    if m:
        tick_no = int(m.group("tick"))
        meta = st.pending_tick_meta.pop(tick_no, {})
        frame = TickFrame(
            tick=tick_no,
            ts=ts,
            duration_s=float(m.group("dur")),
            fph=float(m.group("fph")),
            avg_chunks_per_file=float(m.group("avgc")),
            mbps=float(m.group("mbps")),
            baseline_mode=m.group("baseline"),
            local_derived=meta.get("local_derived"),
            requested=meta.get("requested"),
            granted=meta.get("granted"),
            gate4=meta.get("gate4"),
            cooldown_active=bool(meta.get("cooldown_active", False)),
            admission_ceiling=meta.get("admission_ceiling"),
            small_share_ceiling=meta.get("small_share_ceiling"),
            large_share_ceiling=meta.get("large_share_ceiling"),
            large_target=meta.get("large_target"),
            bdp_lanes=meta.get("bdp_lanes"),
            headroom_probe=st.pending_headroom,
            gates={name: copy.deepcopy(g) for name, g in st.gates.items()},
            samples=st.pending_samples,
            warnings=st.pending_warnings,
            decreases=st.pending_decreases,
        )
        st.pending_samples = []
        st.pending_warnings = []
        st.pending_decreases = []
        st.pending_headroom = False
        return frame

    # -- Anything else at WARNING/ERROR level still worth keeping ---------
    if level in ("WARNING", "ERROR", "CRITICAL"):
        st.pending_warnings.append(msg.strip())
        keep_event("warning" if level == "WARNING" else "error")

    return None


def infer_role_label(path: str) -> str:
    """Best-effort guess at 'sender' vs 'receiver' from the path -- purely
    cosmetic, never affects parsing."""
    lower = path.lower()
    if "recv" in lower or "receiv" in lower or "reciver" in lower:
        return "Receiver"
    if "send" in lower:
        return "Sender"
    return os.path.basename(os.path.dirname(os.path.dirname(path))) or "Run"


def parse_log(path: str, progress_cb: ProgressCB = None,
              event_cap: int = 20000, logger=None) -> ParsedRun:
    """
    Stream-parse one server_debug.log file into a ParsedRun.

    progress_cb(bytes_read, total_bytes) is called periodically so a GUI
    can show a progress bar; safe to pass None.
    """
    t0 = time.time()
    run = ParsedRun(source_path=path, role_label=infer_role_label(path))
    st = _ParserState()

    total_bytes = os.path.getsize(path) or 1
    bytes_read = 0
    last_report = 0
    line_no = 0

    if logger:
        logger.info("parse_log: starting on %s (%.1f MB)", path, total_bytes / 1e6)

    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for raw_line in f:
            line_no += 1
            bytes_read += len(raw_line.encode("utf-8", errors="ignore"))
            line = raw_line.rstrip("\r\n")
            if not line:
                continue

            m = RE_LINE.match(line)
            if not m:
                continue
            run.parsed_lines += 1

            try:
                ts = _parse_ts(m.group("ts"))
            except ValueError:
                continue

            if run.start_ts is None:
                run.start_ts = ts
            run.end_ts = ts

            level = m.group("level")
            msg = m.group("msg")

            try:
                frame = _handle_message(level, msg, ts, m.group("ts"), st, run, event_cap)
            except Exception as exc:  # never let one malformed line kill the whole parse
                if logger:
                    logger.debug("parse_log: skipping line %d due to %r", line_no, exc)
                frame = None

            if frame is not None:
                run.ticks.append(frame)

            if progress_cb and bytes_read - last_report > 1_000_000:
                progress_cb(bytes_read, total_bytes)
                last_report = bytes_read

    run.total_lines = line_no
    if progress_cb:
        progress_cb(total_bytes, total_bytes)

    if logger:
        logger.info(
            "parse_log: done on %s in %.2fs -- %d lines, %d ticks, %d gates, %d events",
            path, time.time() - t0, run.total_lines, len(run.ticks),
            len(run.gate_names), len(run.events),
        )

    return run
