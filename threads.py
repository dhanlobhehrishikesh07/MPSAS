"""
threads.py
──────────
Background thread manager for One Click Server.

Phase 1: Simplified.
  - Firebase streams handle real-time presence (no polling needed for that).
  - ChangeApplier thread runs every 15 s to process the offline change queue.
"""

import threading
import debug_logger as log
import core

LOCAL_CHECK_INTERVAL = 15   # seconds between change-queue sweeps


class ServerThreadManager:

    def __init__(self):
        self._stop       = threading.Event()
        self._threads: list[threading.Thread] = []
        self.server_name = ""
        log.debug("ServerThreadManager created")

    def start(self, server_name: str):
        if self.is_running():
            log.warning("Thread manager already running – ignoring start()")
            return

        self.server_name = server_name
        self._stop.clear()

        # 1. Start Firebase real-time streams
        try:
            core.start_infrastructure_stream(server_name)
        except Exception as e:
            log.error(f"Stream start failed: {e}", exc_info=True)

        # 2. Local change-queue applier (CSV-based offline sync)
        t = threading.Thread(
            name="ChangeApplier",
            target=self._loop_changes,
            daemon=True,
        )
        t.start()
        self._threads.append(t)
        log.info(f"Thread manager started for server: {server_name}")

    def stop(self):
        log.section("THREAD MANAGER STOP")
        self._stop.set()
        core.stop_all_streams()
        for t in self._threads:
            if t.is_alive():
                t.join(timeout=2)
        self._threads.clear()
        log.info("All background tasks stopped")

    def is_running(self) -> bool:
        return bool(self._threads) and not self._stop.is_set()

    def _loop_changes(self):
        log.debug("ChangeApplier: started")
        while not self._stop.wait(LOCAL_CHECK_INTERVAL):
            try:
                result = core.apply_pending_changes(self.server_name)
                if "Applied 0" not in result:
                    log.info(f"[ChangeApplier] {result}")
            except Exception as e:
                log.error(f"[ChangeApplier] Error: {e}", exc_info=True)
        log.debug("ChangeApplier: exiting")


# Module-level singleton
thread_manager = ServerThreadManager()
