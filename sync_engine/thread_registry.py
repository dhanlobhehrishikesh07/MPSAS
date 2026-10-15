"""
sync_engine.thread_registry
──────────────────────────────
Layer 1 — Worker-handle bookkeeping substrate.

Companion: MPSAS_Phase1_Developer_Guide.docx, Section 1A. First file
of MultiGate Phase 1 ("Close the Concurrency-Dispatch Gap") — see
MultiGate_Status_and_Roadmap.docx, Phase 1, Step 1.

This module is pure bookkeeping and nothing else. It does not know what
a "pool" resize means, does not touch TRANSFER_SEMAPHORE /
LARGE_PAYLOAD_SEMAPHORE, and does not import sync_ops.py, apply_ops.py,
or state.py's semaphore machinery. Its only job is answering "what
worker threads currently exist, which pool spawned them, and are they
still alive" — the substrate sync_engine.worker_pool.ElasticWorkerPool
(Section 1B) is built on top of in the next session.

Same tier as state.py (both L1, both own locks guarding data more than
one caller touches), but deliberately a SEPARATE module rather than one
more dict bolted onto state.py — Phase 1's worker-handle bookkeeping is
a distinct concern from state.py's existing pile of L1 responsibilities
(GUI bridge, journal checkpoints, fleet coordination, ...), and giving
it its own file keeps the diff for 1A reviewable as "one new, isolated
thing" rather than "one more edit to an already-large state.py" (see
the developer guide's own Section 1 rationale for why this split exists
at all: state.py is 836 lines and HIGH risk precisely because so many
things already import it).

Data model — one record per registered handle:
  • handle_id   — string, unique for the process lifetime (see
                  register()'s docstring for the exact shape).
  • thread      — the threading.Thread object itself, so a caller that
                  already has a handle_id can still get back to
                  is_alive() / join() / name without a second registry.
  • pool_name   — which ElasticWorkerPool (or any future caller) this
                  worker belongs to. Free-form string, not validated
                  against a fixed pool list, since 1F/1G will add pool
                  names (e.g. "download_pool") this module has no
                  reason to know about in advance.
  • start_time  — time.monotonic() at register() — wall-clock (time.time())
                  is deliberately NOT used, for the same reason the rest
                  of this codebase measures latency with monotonic():
                  immune to NTP/system-clock adjustments mid-run.
  • status      — one of RUNNING / DONE / FAILED (see VALID_STATUSES).

JUDGMENT CALL — "count-active" / "list-active" mean "handle is
registered and its status is RUNNING", NOT "the worker is currently
executing a submitted task". This registry has no concept of busy vs.
idle-waiting-on-a-queue — that is a pool-level distinction (a persistent
worker can be alive-and-idle between tasks), and ElasticWorkerPool
(1B) tracks its own, separate active_count for exactly that reason.
Conflating the two here would make this module's "active" mean two
different things depending on which layer asks — see worker_pool.py's
module docstring for the explicit split.
"""
import itertools
import threading
import time

import debug_logger as log

RUNNING = "running"
DONE = "done"
FAILED = "failed"
VALID_STATUSES = (RUNNING, DONE, FAILED)

_id_counter = itertools.count(1)


class ThreadRegistry:
    """Lock-protected registry of live worker handles.

    Instantiable (not a bare module singleton) so Section 1B's unit
    tests — and any future pool — can exercise a registry in complete
    isolation, exactly as the guide's Acceptance Check for this section
    requires ("passes standalone, no other module changed"). The
    module-level REGISTRY below is the shared instance the real
    application wires every ElasticWorkerPool to by default.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._handles: dict[str, dict] = {}

    def register(self, thread: threading.Thread, pool_name: str,
                 status: str = RUNNING) -> str:
        """Register a live worker thread. Returns a handle_id the caller
        must hold onto — it's the only key unregister()/set_status() can
        use to find this record again.

        handle_id shape: "<pool_name>-<monotonic process-wide counter>"
        — human-readable in logs (you can tell which pool a stuck worker
        belongs to at a glance) while still being guaranteed unique
        across every pool in the process, since the counter is shared
        process-wide rather than per-pool.
        """
        if status not in VALID_STATUSES:
            raise ValueError(f"invalid status {status!r}, must be one of {VALID_STATUSES}")
        handle_id = f"{pool_name}-{next(_id_counter)}"
        with self._lock:
            self._handles[handle_id] = {
                "handle_id": handle_id,
                "thread": thread,
                "pool_name": pool_name,
                "start_time": time.monotonic(),
                "status": status,
            }
        log.debug(f"[ThreadRegistry] register {handle_id} (pool={pool_name})")
        return handle_id

    def set_status(self, handle_id: str, status: str) -> None:
        """Update a registered handle's status in place. No-op (logged,
        not raised) if the handle was already unregistered — a worker
        finishing its shutdown path and a caller marking it FAILED
        concurrently is a benign race, not a bug, and this method must
        never be the thing that crashes a worker's own exit path.
        """
        if status not in VALID_STATUSES:
            raise ValueError(f"invalid status {status!r}, must be one of {VALID_STATUSES}")
        with self._lock:
            rec = self._handles.get(handle_id)
            if rec is None:
                log.debug(f"[ThreadRegistry] set_status({handle_id}, {status}): "
                          f"already unregistered, ignoring")
                return
            rec["status"] = status

    def unregister(self, handle_id: str) -> None:
        """Remove a handle entirely. Called once a worker thread has
        actually exited (not merely finished one task) — e.g. when a
        surplus worker leaves after a pool shrink (its badge is above
        the limit), or if a worker loop dies unexpectedly. Safe to call twice; the second call is a no-op.
        """
        with self._lock:
            removed = self._handles.pop(handle_id, None)
        if removed is not None:
            log.debug(f"[ThreadRegistry] unregister {handle_id}")

    def list_active(self) -> list:
        """Snapshot list of handle records (dict copies — mutating the
        returned dicts never touches the registry's own state) whose
        status is RUNNING. Order is not guaranteed.
        """
        with self._lock:
            return [dict(rec) for rec in self._handles.values()
                    if rec["status"] == RUNNING]

    def count_active(self) -> int:
        """Cheaper than len(list_active()) — no dict copies — for
        callers that only need the count (e.g. a future monitoring
        tick).
        """
        with self._lock:
            return sum(1 for rec in self._handles.values() if rec["status"] == RUNNING)

    def list_all(self) -> list:
        """Snapshot of every registered handle regardless of status.
        Not part of the guide's required 4 operations (register /
        unregister / list-active / count-active) — kept as a small,
        deliberately-unexercised debugging aid, same spirit as
        state.py's get_status_snapshot(). Not covered by the 1A
        Acceptance Check.
        """
        with self._lock:
            return [dict(rec) for rec in self._handles.values()]


# Shared, process-wide registry. Every ElasticWorkerPool (Section 1B)
# registers its persistent workers here by default. A pool may pass its
# own ThreadRegistry() instance instead (used by 1B's own unit tests to
# avoid cross-test pollution of a shared registry) — see worker_pool.py.
REGISTRY = ThreadRegistry()
