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
import debug_logger as log
import core

JANITOR_INTERVAL   = 15 * 60   # 15 min base — gives download threads 5+ min of safe headroom above MIN_ENTRY_AGE
REPLAY_INTERVAL    = 60        # re-check journal every 60 s (in case of missed events)


class ServerThreadManager:

    def __init__(self):
        self._stop         = threading.Event()
        self._threads: list[threading.Thread] = []
        self.server_name   = ""
        self._watcher_stop = threading.Event()
        log.debug("ServerThreadManager created")

    def start(self, server_name: str):
        log.debug(f"[ThreadManager:Start] start() called for server_name={server_name!r}")
        if self.is_running():
            log.warning("Thread manager already running – ignoring start()")
            return

        self.server_name = server_name
        self._stop.clear()
        self._watcher_stop.clear()

        # 1. Firebase infrastructure streams (Registered / Online / Projects)
        try:
            core.start_infrastructure_stream(server_name)
        except Exception as e:
            log.error(f"Infrastructure stream start failed: {e}", exc_info=True)

        # 2. Start per-project streams + watchers for existing projects
        self._start_project_threads()

        # 3. Janitor thread
        t_janitor = threading.Thread(
            name="Janitor",
            target=self._loop_janitor,
            daemon=True,
        )
        t_janitor.start()
        self._threads.append(t_janitor)

        # 3b. Throttle monitor (Gates 0-4 + fleet coordination) — 4C rollout
        # step 3. One monitor per server process (LOCAL_GATES/TRANSFER_SEMAPHORE
        # are process-global, not per-project).
        #
        # v25.4E FIX: previously this passed server_name (this device's own
        # unique identity) as the fleet-quota "project" key. That silently
        # broke fleet coordination for real multi-device use: two different
        # real devices have two different server_names, so each ended up
        # with its OWN separate Fleet/<server_name>/... pool in Firebase and
        # never actually contended for one shared quota — discovered when a
        # real two-device session showed zero shared-lease activity between
        # them (see CHANGES_v25.4E.md). fleet_client.py's own docstring
        # (guide 3.1, "five waiters, one kitchen") is explicit that the
        # fleet layer protects the ONE Drive quota / ONE Firebase project
        # every device in the fleet shares — so the pool key must be
        # something every real device on the same Firebase project has
        # identically, not each device's own identity. core.FLEET_POOL_KEY
        # is derived from FIREBASE_URL for exactly this reason. Per-device
        # identity for lease/heartbeat bookkeeping is unaffected — that
        # still comes from get_device_name(), used internally by
        # fleet_client regardless of what "project" string is passed here.
        try:
            core.start_monitor(core.FLEET_POOL_KEY)
        except Exception as e:
            log.error(f"ThrottleMonitor start failed: {e}", exc_info=True)

        # 4. Project discovery thread
        # (handles projects created AFTER server start via Firebase stream)
        t_proj = threading.Thread(
            name="ProjectDiscovery",
            target=self._loop_project_discovery,
            daemon=True,
        )
        t_proj.start()
        self._threads.append(t_proj)

        log.info(f"Thread manager started for server: {server_name}")

    def full_start(self, server_name: str):
        """v24: the complete 'turn Layer 3 on' sequence — same four calls,
        same order, the local GUI Start Server button always made:
        ensure_dirs -> register_server -> mark_online -> start(). Exists
        here (not in gui.py) so a remote icl command and the local button
        both funnel through one implementation instead of two that can
        silently drift apart -- this is the v23 Layer3-Start/telemetry-dot
        gap fix. Only calls core.* facade functions the GUI already called
        directly; does not touch sync_engine internals, and starts no new
        thread of its own (runs on whichever thread the caller is already
        on: Tk main thread locally, icl_loader's per-command thread
        remotely)."""
        log.debug(f"[ThreadManager:FullStart] full_start() called for server_name={server_name!r}")
        core.ensure_dirs()
        core.register_server(server_name)
        core.mark_online(server_name)
        self.start(server_name)

    def full_stop(self):
        """v24: mirror of full_start() -- stops the engine AND marks the
        device offline (Online_Servers_Activated/{name}), same as the
        local Stop button always did. Remote shutdown previously called
        bare .stop(), leaving mark_offline() never called -- same class
        of gap as the Start side."""
        log.debug("[ThreadManager:FullStop] full_stop() called")
        name = self.server_name
        self.stop()
        if name:
            core.mark_offline(name)

    def stop(self):
        log.section("THREAD MANAGER STOP")
        self._stop.set()
        self._watcher_stop.set()
        core.stop_monitor()
        core.stop_all_streams()
        core.stop_project_watchers()
        for t in self._threads:
            if t.is_alive():
                t.join(timeout=2)
        self._threads.clear()
        log.info("All background tasks stopped")

    def is_running(self) -> bool:
        running = bool(self._threads) and not self._stop.is_set()
        log.debug(f"[ThreadManager:IsRunning] {running} (threads={len(self._threads)})")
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
                target=core.replay_journal,
                args=(proj_name,),
                daemon=True,
            )
            t_replay.start()
            self._threads.append(t_replay)

            log.info(f"[ThreadManager] Project init complete: {proj_name}")
        except Exception as e:
            log.error(f"[ThreadManager] Project init failed for {proj_name}: {e}", exc_info=True)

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