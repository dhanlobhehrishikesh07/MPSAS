"""
threads.py
──────────
Background thread manager for One Click Server – Phase 2.

Phase 2 threads:
  1. Firebase infrastructure stream (Registered/Online/Projects)
  2. Per-project file watchers
  3. Per-project Firebase journal/transfer streams
  4. Journal replay on startup (catch up after being offline)
  5. Periodic Janitor (cleanup Drive + prune journal)
"""

import threading
import time

import debug_logger as log
import core
from sync_engine import engine_settings as _engine_settings
from sync_engine import stop_status as _stop_status

JANITOR_INTERVAL   = 15 * 60   # 15 min base — gives download threads 5+ min of safe headroom above MIN_ENTRY_AGE
REPLAY_INTERVAL    = 60        # re-check journal every 60 s (in case of missed events)

# Task 6A — engine lifecycle states. STOPPED -> STARTING -> RUNNING ->
# DRAINING -> STOPPED. Every start, stop and restart (GUI, ICL, SCL) takes
# the same lock, so two commands can never run two engines at once.
STOPPED, STARTING, RUNNING, DRAINING = "STOPPED", "STARTING", "RUNNING", "DRAINING"

# "argument not given" marker shared with engine_settings.resolve_drain().
_UNSET = _engine_settings._UNSET


def _step(report: dict, name: str, fn, *args):
    """Run one stop step. A failing step is logged and recorded, and the
    stop carries on: the engine must always be able to stop."""
    try:
        result = fn(*args)
        report[name] = result
        return result
    except Exception as e:
        log.error(f"[ThreadManager:Stop] step '{name}' failed: {e}", exc_info=True)
        report[name] = {"error": str(e)}
        return None


class StopHandle:
    """What begin_stop() hands back (task 6D-1). One per closing. `done` is
    set when the stop has ended; `report` is the stop report (or None);
    `error` is the error text if the closer itself failed; `requests`
    counts how many callers asked for this same closing (more than 1 means
    "already closing": the later callers joined the running one)."""

    def __init__(self):
        self.done = threading.Event()
        self.report = None
        self.error = None
        self.requests = 1
        self.thread = None


class ServerThreadManager:

    def __init__(self):
        self._stop         = threading.Event()
        self._threads: list[threading.Thread] = []
        self.server_name   = ""
        self._watcher_stop = threading.Event()
        self._lifecycle_lock = threading.RLock()
        self._state = STOPPED
        self._force_stop = threading.Event()
        self.last_stop_report: dict = {}
        # Task 6D-1: the dedicated closer (one at a time) and its handle
        self._closer_lock = threading.Lock()
        self._closer = None
        # Task 6C: what begin_run() said about the previous run, and how each
        # project's start-up scan ended (running / complete / incomplete)
        self.run_info: dict = {"unclean": False, "first_run": False, "scan_since": None}
        self._scan_status: dict = {}
        self._scan_lock = threading.Lock()
        # Task 6D-5 (D1): the thread that closes Firebase listeners during a stop
        self._stream_closer = None
        self._stream_close_started = 0.0
        self._stream_close_took = None
        log.debug("ServerThreadManager created")

    @property
    def state(self) -> str:
        """STOPPED, STARTING, RUNNING or DRAINING (read without the lock)."""
        return self._state

    # ── start ───────────────────────────────────────────────────────
    #
    # Order (inside out): pools reopen -> throttle monitor -> mark online
    # (full_start only) -> intake (infrastructure stream, per-project
    # streams, watchers, replay) -> janitor -> project discovery. The
    # throttle monitor now starts BEFORE intake, so the very first transfer
    # is already throttled.

    def start(self, server_name: str):
        with self._lifecycle_lock:
            self._start_locked(server_name, mark_online=False)

    def _start_locked(self, server_name: str, mark_online: bool):
        log.debug(f"[ThreadManager:Start] start() called for server_name={server_name!r}")
        if self._state in (STARTING, RUNNING):
            log.warning("Thread manager already running – ignoring start()")
            if mark_online:
                core.mark_online(server_name)
            return

        self._state = STARTING
        try:
            self.server_name = server_name
            self._stop.clear()
            self._watcher_stop.clear()
            self._force_stop.clear()

            # 0a. Task 6C: arm the run marker (running = True) and learn whether the
            # previous run stopped cleanly; an unclean one means recovery mode
            try:
                self.run_info = core.begin_run(server_name)
            except Exception as e:
                log.error(f"Run-state begin failed: {e}", exc_info=True)
                self.run_info = {"unclean": False, "first_run": False, "scan_since": None}
            with self._scan_lock:
                self._scan_status = {}

            # 0. Pools: reopen (no-op on a first start) and clear the stop flag
            core.reopen_pools()

            # 0b. Task 6B: read the pending list the last stop saved (entries
            # stay on the desk until they are resumed, so a stop before the
            # resume finishes saves them again)
            try:
                core.load_pending()
            except Exception as e:
                log.error(f"Pending list load failed: {e}", exc_info=True)

            # 1. Throttle monitor (Gates 0-4 + fleet coordination) — 4C rollout
            # step 3. One monitor per server process (LOCAL_GATES/TRANSFER_SEMAPHORE
            # are process-global, not per-project).
            #
            # v25.4E FIX: the fleet-quota "project" key is core.FLEET_POOL_KEY,
            # derived from FIREBASE_URL, NOT this device's server_name: every
            # real device on the same Firebase project must share ONE pool
            # key or they never contend for one shared quota (see
            # CHANGES_v25.4E.md and fleet_client.py guide 3.1, "five waiters,
            # one kitchen"). Per-device identity for lease/heartbeat
            # bookkeeping still comes from get_device_name().
            try:
                core.start_monitor(core.FLEET_POOL_KEY)
            except Exception as e:
                log.error(f"ThrottleMonitor start failed: {e}", exc_info=True)

            # 2. Mark online, now that the engine core is ready (full_start only)
            if mark_online:
                core.mark_online(server_name)

            # 3. Intake. Firebase infrastructure streams (Registered / Online / Projects)
            try:
                core.start_infrastructure_stream(server_name)
            except Exception as e:
                log.error(f"Infrastructure stream start failed: {e}", exc_info=True)

            #    ... per-project streams + watchers for existing projects
            self._start_project_threads()

            # 4. Janitor thread
            t_janitor = threading.Thread(
                name="Janitor",
                target=self._loop_janitor,
                daemon=True,
            )
            t_janitor.start()
            self._threads.append(t_janitor)

            # 5. Project discovery thread
            # (handles projects created AFTER server start via Firebase stream)
            t_proj = threading.Thread(
                name="ProjectDiscovery",
                target=self._loop_project_discovery,
                daemon=True,
            )
            t_proj.start()
            self._threads.append(t_proj)

            # 6. Task 6B: resume saved work on its own thread, now that intake
            # is open (a download needs the Firebase state the streams deliver,
            # an upload needs the registered-device list); new work flows at
            # the same time.
            try:
                n_pending = core.pending_count()
            except Exception:
                n_pending = 0
            if n_pending > 0:
                t_resume = threading.Thread(
                    name="PendingResume",
                    target=self._run_resume,
                    daemon=True,
                )
                t_resume.start()
                self._threads.append(t_resume)

            self._state = RUNNING
            log.info(f"Thread manager started for server: {server_name}")
        except BaseException:
            # Start failed part-way (e.g. mark_online raised): undo what was
            # started so the next Start begins clean.
            self._stop.set()
            self._watcher_stop.set()
            try:
                core.stop_monitor()
            except Exception:
                pass
            self._state = STOPPED
            raise

    def full_start(self, server_name: str):
        """v24: the complete 'turn Layer 3 on' sequence: ensure_dirs ->
        register_server -> start(), with mark_online now done inside the
        start sequence once the engine core is ready (task 6A). Exists
        here (not in gui.py) so a remote icl command and the local button
        both funnel through one implementation instead of two that can
        silently drift apart -- this is the v23 Layer3-Start/telemetry-dot
        gap fix. Only calls core.* facade functions the GUI already called
        directly; does not touch sync_engine internals, and starts no new
        thread of its own (runs on whichever thread the caller is already
        on: Tk main thread locally, icl_loader's per-command thread
        remotely)."""
        log.debug(f"[ThreadManager:FullStart] full_start() called for server_name={server_name!r}")
        with self._lifecycle_lock:
            core.ensure_dirs()
            core.register_server(server_name)
            self._start_locked(server_name, mark_online=True)

    # ── stop ────────────────────────────────────────────────────────
    #
    # Order (outside in): DRAINING -> intake closed (watchers, streams,
    # janitor, discovery) -> top-level pools closed (new files refused,
    # queued files removed and logged) -> drain (running files finish; their
    # chunk pools stay open) -> hard stage at the deadline / stall / Force
    # stop (queued chunks fail fast and report) -> all pools closed and
    # retired -> pending list saved -> throttle monitor stopped LAST -> checkpoints flushed again
    # (after the drain) -> threads joined -> run marker cleared -> STOPPED.

    def stop(self, drain_deadline_s=_UNSET, stall_guard_s=_UNSET):
        """Stop the engine. drain_deadline_s: seconds to let running files
        finish (None = wait until done); stall_guard_s: end the wait early if
        no bytes moved for this long (0/None = off). Not given: read from
        engine_settings.json (default 30 s and 120 s). Returns a report dict
        (also kept as last_stop_report)."""
        with self._lifecycle_lock:
            if self._state == STOPPED:
                log.debug("[ThreadManager:Stop] already stopped – nothing to do")
                return self.last_stop_report
            return self._stop_locked(drain_deadline_s, stall_guard_s)

    def _stop_locked(self, drain_deadline_s, stall_guard_s) -> dict:
        log.section("THREAD MANAGER STOP")
        self._state = DRAINING
        self._force_stop.clear()
        t0 = time.monotonic()
        deadline, stall = core.resolve_drain(drain_deadline_s, stall_guard_s)
        _stop_status.begin(DRAINING, deadline)
        report = {"deadline_s": deadline, "stall_guard_s": stall}
        log.info(f"[ThreadManager:Stop] draining: deadline={deadline}s "
                 f"(None = until done), stall guard={stall}s")

        # 1. Intake closed
        self._stop.set()
        self._watcher_stop.set()
        _step(report, "watchers", core.stop_project_watchers)
        # Task 6D-5 (D1): closing the Firebase listeners can block for 9 to 60 s.
        # It runs on its own thread so the drain clock starts now, not after it.
        # Events that arrive in the meantime meet closed pools and are saved as
        # pending work. The thread is joined before the second checkpoint flush.
        report["streams"] = self._start_stream_closer()

        # 2. New files refused; files that had not started are removed and logged
        dropped = _step(report, "not_started", core.close_top_level_pools) or {}
        report["not_started"] = {k: len(v) for k, v in dropped.items()} if dropped else {}

        # 3. Drain: running files finish, their chunk pools stay open.
        # Task 6D-1: progress goes to the status board, and a force_stop.flag
        # file (written by the SCL guard) ends the wait.
        _stop_status.update(phase="draining")
        drain = _step(report, "drain", lambda: core.drain_top_level(
            deadline, stall, self._force_stop, poll=0.1, progress=self._on_drain_progress))

        # 4. Hard stage when the drain did not end clean
        if drain is None or drain.get("result") != "clean":
            _stop_status.update(phase="hard_stage")
            _step(report, "hard_stage", core.hard_stage)

        # 5. All pools closed and retired
        _stop_status.update(phase="closing_pools")
        pools = _step(report, "pools", core.close_all_pools)
        if isinstance(pools, list):
            report["pools"] = [{k: v for k, v in r.items() if k != "dropped_tasks"} for r in pools]

        # 5b. Task 6B: save what is still pending (queued, refused, interrupted,
        # or still running as a straggler) so the next start resumes it
        _stop_status.update(phase="saving")
        saved = _step(report, "pending", core.save_pending)
        if not (isinstance(report.get("pending"), dict) and "error" in report["pending"]):
            report["pending"] = str(saved) if saved else None   # keep a recorded failure visible

        # 6. Throttle monitor stopped last
        _stop_status.update(phase="monitor_stop")
        _step(report, "monitor", lambda: core.stop_monitor())

        # 7. Second checkpoint flush, now that the drain is over (task 6D-5: the
        # listener close has been running beside the drain; wait for it here,
        # a bounded time, then flush)
        report["streams_closed"] = self._join_stream_closer()
        _step(report, "flush", core.flush_dirty_checkpoints)

        for t in self._threads:
            if t.is_alive():
                t.join(timeout=2)
        self._threads.clear()

        # 8. Task 6C: the very last step. Only now does the marker say "clean"; the
        # scan watermark moves up only if every start-up scan finished.
        with self._scan_lock:
            statuses = dict(self._scan_status)
        report["scans"] = statuses
        _step(report, "run_state", core.end_run, all(v == "complete" for v in statuses.values()))

        report["elapsed_s"] = round(time.monotonic() - t0, 3)
        self.last_stop_report = report
        self._state = STOPPED
        # Task 6D-1: the board says finished only now, after the state flip
        _result = drain.get("result") if isinstance(drain, dict) else "error"
        _left = drain.get("files_left", 0) if isinstance(drain, dict) and _result != "clean" else 0
        _stop_status.finish(STOPPED, _result, _left)
        _stop_status.clear_force_flag()
        log.info(f"All background tasks stopped in {report['elapsed_s']}s")
        return report

    # Task 6D-5 (D1): how long the end of the stop waits for the listener close
    # to finish. It usually finished during the drain; a stuck close is left
    # behind (daemon thread) and named in the log rather than holding the stop.
    STREAM_CLOSE_JOIN_S = 10.0

    def _start_stream_closer(self) -> str:
        """Close the Firebase listeners on their own thread (see _stop_locked)."""
        t = threading.Thread(name="StreamCloser", target=self._close_streams_worker, daemon=True)
        self._stream_closer = t
        self._stream_close_started = time.monotonic()
        self._stream_close_took = None
        t.start()
        return "closing in background"

    def _close_streams_worker(self):
        try:
            core.close_listeners()
        except Exception as e:
            log.error(f"[ThreadManager:Stop] listener close failed: {e}", exc_info=True)
        finally:
            self._stream_close_took = round(time.monotonic() - self._stream_close_started, 3)
            log.info(f"[ThreadManager:Stop] Firebase listeners closed in {self._stream_close_took}s")

    def _join_stream_closer(self):
        t = getattr(self, "_stream_closer", None)
        if t is None:
            return None
        t.join(timeout=self.STREAM_CLOSE_JOIN_S)
        if t.is_alive():
            log.warning(f"[ThreadManager:Stop] Firebase listeners still closing after "
                        f"{self.STREAM_CLOSE_JOIN_S:.0f}s extra wait; continuing "
                        f"(the close ends by itself; the stop does not wait longer)")
            return "still closing"
        self._stream_closer = None
        return f"closed in {self._stream_close_took}s"

    def _run_resume(self):
        try:
            core.resume_pending(stop_event=self._stop)
        except Exception as e:
            log.error(f"[ThreadManager:Resume] pending resume failed: {e}", exc_info=True)

    def _on_drain_progress(self, files_left: int, elapsed_s: float) -> None:
        """Called by the drain loop every poll (task 6D-1): look for the
        force flag, and keep the status board current (file write throttled)."""
        try:
            if _stop_status.force_flag_present():
                log.warning("[ThreadManager:Force] force_stop.flag found - going to the hard stage")
                _stop_status.clear_force_flag()
                self._force_stop.set()
            _stop_status.update(write=False, phase="draining", files_left=files_left)
        except Exception as e:
            log.debug(f"[ThreadManager:Progress] status update failed: {e}")

    # ── the closer (task 6D-1) ──────────────────────────────────────
    #
    # begin_stop() hands the whole stop to one dedicated closer thread and
    # returns at once, so the caller (the Tk window, an ICL command thread)
    # stays free. Only one closer runs at a time; a second request while one
    # is running joins it (handle.requests goes up) instead of starting
    # another. The caller may watch stop_status() and call
    # request_force_stop(); it never closes anything itself.

    def begin_stop(self, drain_deadline_s=_UNSET, stall_guard_s=_UNSET) -> StopHandle:
        with self._closer_lock:
            h = self._closer
            if h is not None and not h.done.is_set():
                h.requests += 1
                log.info(f"[ThreadManager:Closer] already closing - request #{h.requests} joined")
                return h
            h = StopHandle()
            if self._state == STOPPED:
                h.report = {"result": "already_stopped"}
                h.done.set()
                return h
            self._closer = h
            h.thread = threading.Thread(target=self._closer_main,
                                        args=(h, drain_deadline_s, stall_guard_s),
                                        name="Closer", daemon=True)
            h.thread.start()
            return h

    def _closer_main(self, h: StopHandle, drain_deadline_s, stall_guard_s) -> None:
        try:
            h.report = self.full_stop(drain_deadline_s, stall_guard_s)
        except Exception as e:
            h.error = str(e)
            log.error(f"[ThreadManager:Closer] stop failed: {e}", exc_info=True)
        finally:
            h.done.set()

    def stop_status(self) -> dict:
        """The status board plus the live engine state (read without the lock)."""
        b = _stop_status.snapshot()
        b["state"] = self._state
        return b

    def request_force_stop(self) -> bool:
        """Force stop: end the drain wait now and go straight to the hard
        stage. Does not take the lifecycle lock (it must be able to
        interrupt a drain that is holding it). Returns False, and does
        nothing, when no drain is running."""
        if self._state != DRAINING:
            log.debug("[ThreadManager:Force] no drain running – ignored")
            return False
        log.warning("[ThreadManager:Force] force stop requested")
        self._force_stop.set()
        return True

    def full_stop(self, drain_deadline_s=_UNSET, stall_guard_s=_UNSET):
        """v24: mirror of full_start() -- stops the engine AND marks the
        device offline (Online_Servers_Activated/{name}), same as the
        local Stop button always did. Remote shutdown previously called
        bare .stop(), leaving mark_offline() never called -- same class
        of gap as the Start side."""
        log.debug("[ThreadManager:FullStop] full_stop() called")
        with self._lifecycle_lock:
            name = self.server_name
            report = self.stop(drain_deadline_s, stall_guard_s)
            if name:
                core.mark_offline(name)
            return report

    def restart(self, server_name: str = None, drain_deadline_s=_UNSET, stall_guard_s=_UNSET):
        """Full stop, then full start, as one step nobody can interleave with."""
        with self._lifecycle_lock:
            name = server_name or self.server_name
            if not name:
                raise ValueError("No server_name available to restart with.")
            if self._state != STOPPED:
                self.full_stop(drain_deadline_s, stall_guard_s)
            self.full_start(name)

    def is_running(self) -> bool:
        """True while STARTING or RUNNING. During DRAINING it is False, the
        same answer the old stop flag gave; use .state to tell them apart."""
        running = self._state in (STARTING, RUNNING)
        log.debug(f"[ThreadManager:IsRunning] {running} (state={self._state}, threads={len(self._threads)})")
        return running

    def _start_project_threads(self):
        """Start watcher + stream + journal replay for each known project."""
        for proj_name in list(core.LIVE_STATE["projects"].keys()):
            self._init_project(proj_name)

    def _init_project(self, proj_name: str):
        """Initialise all sync infrastructure for a single project."""
        try:
            # Subscribe to journal + transfer streams
            core.subscribe_project_streams(proj_name, self._stop)

            # Start file watcher
            core.start_project_watcher(proj_name, self._watcher_stop)

            # Replay missed journal entries
            t_replay = threading.Thread(
                name=f"Replay-{proj_name}",
                target=self._replay_then_catch_up,
                args=(proj_name,),
                daemon=True,
            )
            t_replay.start()
            self._threads.append(t_replay)

            log.info(f"[ThreadManager] Project init complete: {proj_name}")
        except Exception as e:
            log.error(f"[ThreadManager] Project init failed for {proj_name}: {e}", exc_info=True)

    def _set_scan(self, proj_name: str, status: str):
        with self._scan_lock:
            self._scan_status[proj_name] = status

    def _replay_then_catch_up(self, proj_name: str):
        """Task 6C: replay missed journal entries, then (after a crash) run the
        reconciliation pass at once, then the start-up catch-up scan for files
        that were never uploaded. In this order so the local inventory is as
        current as the journal can make it before the scan judges what is
        untracked."""
        self._set_scan(proj_name, "running")
        try:
            core.replay_journal(proj_name)
        except Exception as e:
            log.error(f"[ThreadManager] Replay failed for {proj_name}: {e}", exc_info=True)
        if self._stop.is_set():
            self._set_scan(proj_name, "incomplete")
            return
        try:
            recovery = bool(self.run_info.get("unclean"))
            if recovery:
                core.run_recovery_reconciliation(proj_name)
            report = core.run_catch_up(
                proj_name, self._stop, since=self.run_info.get("scan_since"),
                mode=core.resolve_catch_up(), recovery=recovery)
            self._set_scan(proj_name, "complete" if report.get("complete") else "incomplete")
        except Exception as e:
            log.error(f"[ThreadManager] Catch-up scan failed for {proj_name}: {e}", exc_info=True)
            self._set_scan(proj_name, "incomplete")

    def _loop_janitor(self):
        """Periodically clean up Drive and prune journal.
        FIX: Base interval raised to 15 min to give MIN_ENTRY_AGE (5 min) + 10 min buffer.
        FIX: Adaptive backoff increases interval further when backlog is large.
        This ensures Janitor NEVER races ahead of active download threads.
        """
        log.debug("Janitor: started")
        interval = JANITOR_INTERVAL
        while not self._stop.wait(interval):
            try:
                for proj_name in list(core.LIVE_STATE["projects"].keys()):
                    core.run_janitor(proj_name)
                total_pending = sum(
                    len(core.PROJECT_SYNC_STATE.get(p, {}).get("transfer", {}))
                    for p in core.LIVE_STATE["projects"]
                )
                if total_pending > 1000:
                    interval = min(30 * 60, JANITOR_INTERVAL * 2)
                    log.debug(f"[Janitor] Backlog={total_pending} — slowing to {interval//60}min cycle")
                else:
                    interval = JANITOR_INTERVAL
            except Exception as e:
                log.error(f"[Janitor] Error: {e}", exc_info=True)
        log.debug("Janitor: exiting")

    def _loop_project_discovery(self):
        """
        Watches for new projects added to Firebase after startup
        and initialises their threads.
        """
        log.debug("ProjectDiscovery: started")
        known_projects = set(core.LIVE_STATE["projects"].keys())

        while not self._stop.wait(10):  # check every 10 s
            try:
                current_projects = set(core.LIVE_STATE["projects"].keys())
                new_projects = current_projects - known_projects
                for proj in new_projects:
                    log.info(f"[Discovery] New project detected: {proj}")
                    self._init_project(proj)
                known_projects = current_projects
            except Exception as e:
                log.error(f"[ProjectDiscovery] {e}", exc_info=True)
        log.debug("ProjectDiscovery: exiting")


# Module-level singleton
thread_manager = ServerThreadManager()