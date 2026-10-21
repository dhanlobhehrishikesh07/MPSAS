"""
gui_stop_controller.py
──────────────────────
Task 6D-3. The logic behind the GUI's Stop, Force stop, drain selector and
window close, with no tkinter in it, so it can be tested without a screen.
gui.py asks this class what to show and what to do and applies the answer.

What it decides
    view()          what the status line and the buttons show right now:
                    offline / online / closing, which buttons are enabled,
                    whether the Force stop button is visible. It reads the
                    thread manager's state and status board, so a closing
                    started by a remote command (ICL) or the SCL guard shows
                    up exactly like one started by the local button. While
                    closing it says CLOSING, never OFFLINE (the old window
                    showed OFFLINE and enabled Start during a drain).
    click_stop()    hands the stop to the dedicated closer (begin_stop) and
                    returns at once; the window thread never waits for it.
    click_force()   the shared Force stop.
    close_action()  what closing the window should do: exit now, ask first,
                    or wait for the stop that is already running.
    drain choices   30 s, 60 s, until done, or a custom number of seconds,
                    saved in engine_settings.json: the one wall rule that
                    the engine, remote stop and the SCL guard all read.
"""
import math
import threading
import time

import debug_logger as log
from sync_engine import engine_settings

STOPPED, STARTING, RUNNING, DRAINING = "STOPPED", "STARTING", "RUNNING", "DRAINING"

PHASE_TEXT = {
    "intake_closed": "closing the doors",
    "draining": "waiting for running files",
    "hard_stage": "stopping the rest",
    "closing_pools": "closing pools",
    "saving": "saving the pending list",
    "monitor_stop": "final steps",
    "done": "finishing",
}

DRAIN_PRESETS = [("30 seconds", 30.0), ("60 seconds", 60.0)]
UNTIL_DONE = "Until done"
CUSTOM = "Custom..."
MAX_CUSTOM_S = 86400.0


class StartHandle:
    """What click_start() hands back (task 6D-5, D2). `done` is set when the
    start sequence has ended; `error` is the error text if it failed."""

    def __init__(self):
        self.done = threading.Event()
        self.error = None
        self.t0 = time.monotonic()
        self.thread = None


class StopController:
    def __init__(self, thread_manager, settings=engine_settings):
        self.tm = thread_manager
        self.settings = settings
        self._start_handle = None      # the starter this window started (task 6D-5)
        self._start_reported = None
        self._start_lock = threading.Lock()
        self._start_seen_at = None     # first time a start (maybe remote) was seen
        self._handle = None            # the closer this window started
        self._reported = None          # last finished handle already handed out
        self._close_requested = False
        self._force_sent = False

    # ── what is going on ────────────────────────────────────────────────
    @property
    def closing(self) -> bool:
        h = self._handle
        return self.tm.state == DRAINING or (h is not None and not h.done.is_set())

    @property
    def starting(self) -> bool:
        """The engine is starting: the Start button's own starter is still
        running, or a remote start has put the state at STARTING. The start
        takes minutes on a real machine (bandwidth calibration)."""
        h = self._start_handle
        return self.tm.state == STARTING or (h is not None and not h.done.is_set())

    def view(self, device_name: str = "") -> dict:
        st = self.tm.state
        if not self.closing and self.starting:
            if self._start_seen_at is None:
                h = self._start_handle
                self._start_seen_at = h.t0 if h is not None else time.monotonic()
            el = time.monotonic() - self._start_seen_at
            text = f"◐  STARTING  {device_name} · getting ready (bandwidth check) · {el:.0f}s".replace("  ·", " ·")
            return {"mode": "starting", "text": text, "color": "yellow", "running": False,
                    "start_enabled": False, "stop_enabled": False, "force_visible": False,
                    "force_text": "⚡  Force stop", "force_enabled": False,
                    "files_left": 0, "elapsed_s": el, "phase": "starting"}
        self._start_seen_at = None
        if self.closing:
            board = self.tm.stop_status() if st == DRAINING else {}
            phase = board.get("phase", "")
            left = int(board.get("files_left") or 0)
            el = float(board.get("elapsed_s") or 0.0)
            if st != DRAINING:
                what = "starting to close"
            elif phase == "draining":
                what = f"{left} file(s) left"
            elif phase in ("", "intake_closed"):
                # Task 6D-5 (D3): the count is not known until the drain starts;
                # "0 file(s) left" here was wrong while a file was uploading
                what = "closing the doors"
            else:
                what = PHASE_TEXT.get(phase, phase)
            text = f"◐  CLOSING  {device_name} · {what} · {el:.0f}s".replace("  ·", " ·")
            return {"mode": "closing", "text": text, "color": "yellow", "running": False,
                    "start_enabled": False, "stop_enabled": False, "force_visible": True,
                    "force_text": "⚡  Forcing…" if self._force_sent else "⚡  Force stop",
                    "force_enabled": not self._force_sent,
                    "files_left": left, "elapsed_s": el, "phase": phase}
        self._force_sent = False
        if st in (STARTING, RUNNING):
            return {"mode": "online", "text": f"● ONLINE  {device_name}", "color": "green",
                    "running": True, "start_enabled": False, "stop_enabled": True,
                    "force_visible": False, "force_text": "⚡  Force stop", "force_enabled": False,
                    "files_left": 0, "elapsed_s": 0.0, "phase": ""}
        return {"mode": "offline", "text": "○  OFFLINE", "color": "red",
                "running": False, "start_enabled": True, "stop_enabled": False,
                "force_visible": False, "force_text": "⚡  Force stop", "force_enabled": False,
                "files_left": 0, "elapsed_s": 0.0, "phase": ""}

    # ── actions ─────────────────────────────────────────────────────────
    def click_start(self, device_name: str):
        """Start the engine on its own thread and return its handle at once
        (task 6D-5, D2). The window thread never runs the start sequence: it
        takes minutes (bandwidth calibration) and froze the window ("Not
        Responding"). Returns the running handle when a start is already under
        way; None when the engine is already running or is closing."""
        with self._start_lock:
            h = self._start_handle
            if h is not None and not h.done.is_set():
                return h
            if self.closing or self.tm.state in (STARTING, RUNNING):
                return None
            h = StartHandle()

            def _run():
                try:
                    self.tm.full_start(device_name)
                except BaseException as e:           # the window shows it
                    h.error = str(e) or e.__class__.__name__
                    log.error(f"[GUI:Start] start failed for '{device_name}': {e}", exc_info=True)
                finally:
                    h.done.set()

            h.thread = threading.Thread(name="GuiStarter", target=_run, daemon=True)
            self._start_handle = h
            h.thread.start()
            return h

    def take_start_finished(self):
        """Once per local start: the handle when the starter has finished."""
        h = self._start_handle
        if h is not None and h.done.is_set() and h is not self._start_reported:
            self._start_reported = h
            return h
        return None

    def click_stop(self):
        """Start the stop on the closer and return its handle, or None if the
        engine is not running (nothing to stop). Never waits."""
        if self.tm.state == STOPPED and not self.closing:
            return None
        self._handle = self.tm.begin_stop()
        return self._handle

    def click_force(self) -> bool:
        if not self.closing:
            return False
        ok = bool(self.tm.request_force_stop())
        self._force_sent = self._force_sent or ok
        return ok

    def take_finished(self):
        """Once per local stop: the handle when the closer has finished, so
        the window can do its after-stop work exactly once; otherwise None."""
        h = self._handle
        if h is not None and h.done.is_set() and h is not self._reported:
            self._reported = h
            return h
        return None

    # ── closing the window ──────────────────────────────────────────────
    def close_action(self) -> str:
        """exit     nothing running: close now.
        confirm  engine running: ask "stop and exit?" first.
        wait     a stop is already running: let it finish, then exit.
        wait_again  the window was already waiting and the user pressed X
                 again: offer Force stop."""
        if self.closing:
            return "wait_again" if self._close_requested else "wait"
        if self.tm.state in (STARTING, RUNNING):
            return "confirm"
        return "exit"

    def begin_close(self):
        """The window will exit when the stop ends. Starts the stop if the
        engine is still running; joins it if one is already closing."""
        self._close_requested = True
        if self.tm.state in (STARTING, RUNNING) or self.closing:
            return self.click_stop()
        return None

    def exit_ready(self) -> bool:
        return self._close_requested and not self.closing

    @property
    def close_requested(self) -> bool:
        return self._close_requested

    # ── the drain selector (the one wall rule) ──────────────────────────
    def current_drain_label(self) -> str:
        s = self.settings.load()
        if s.get("drain_mode") == "until_done":
            return UNTIL_DONE
        v = float(s.get("drain_deadline_s", 30))
        for label, secs in DRAIN_PRESETS:
            if v == secs:
                return label
        return f"{v:g} seconds (custom)"

    def drain_values(self) -> list:
        values = [label for label, _ in DRAIN_PRESETS] + [UNTIL_DONE, CUSTOM]
        cur = self.current_drain_label()
        if cur not in values:
            values.insert(0, cur)
        return values

    def choose_drain(self, label: str) -> str:
        """Save a choice. Returns "saved", "custom_needed" (the window must
        ask for a number and call set_drain_seconds) or "unchanged"."""
        if label == CUSTOM:
            return "custom_needed"
        s = self.settings.load()
        if label == UNTIL_DONE:
            s["drain_mode"] = "until_done"
        else:
            secs = dict(DRAIN_PRESETS).get(label)
            if secs is None:
                return "unchanged"         # the "(custom)" entry that is already saved
            s["drain_mode"], s["drain_deadline_s"] = "seconds", secs
        self.settings.save(s)
        return "saved"

    def set_drain_seconds(self, value) -> float:
        """Save a custom drain time. Raises ValueError with a plain message
        for anything that is not a sensible number of seconds."""
        try:
            v = float(value)
        except (TypeError, ValueError):
            raise ValueError("Enter a number of seconds.")
        if not math.isfinite(v) or v <= 0:
            raise ValueError("Enter a number of seconds greater than 0.")
        if v > MAX_CUSTOM_S:
            raise ValueError("That is more than 24 hours. Use 'Until done' instead.")
        s = self.settings.load()
        s["drain_mode"], s["drain_deadline_s"] = "seconds", v
        self.settings.save(s)
        return v
