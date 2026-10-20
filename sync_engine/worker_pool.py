"""
sync_engine.worker_pool
──────────────────────────
Layer 1 — ElasticWorkerPool (persistent, resizable worker pool).

Companion: MPSAS_Phase1_Developer_Guide.docx, Section 1B. Second file of
MultiGate Phase 1 — see MultiGate_Status_and_Roadmap.docx, Phase 1, Step 2
("Build sync_engine/worker_pool.py — replace TRANSFER_SEMAPHORE /
LARGE_PAYLOAD_SEMAPHORE's raw thread-per-file spawns with persistent,
resizable worker pools"). Depends only on sync_engine.thread_registry
(Section 1A) — nothing in this file imports sync_ops.py, apply_ops.py,
or state.py. Per the guide: "No wiring into sync_ops.py, apply_ops.py,
or state.py yet — test it in isolation with a synthetic workload
function." That wiring is Sections 1C/1D (state.py) and 1E/1F
(the actual dispatch sites) — later sessions.

Fixed-shape public API (frozen by this session — every later Phase 1
session standardizes on it, per the guide's own "interface between them
already frozen by the prior session" rule):
  • submit(fn, *args, **kwargs) — enqueue a unit of work for one of the
    pool's persistent workers to run.
  • resize(new_limit)           — grow/shrink the pool's target worker
    count. Grow is immediate; a shrink takes effect as each surplus
    worker finishes its current task. Never resizes below 1 (same non-negotiable rule as
    state.resize_transfer_semaphore(), for the same reason: a
    fully-starved pool is a worse failure than one running slower than
    ideal).
  • current_limit                — property, the pool's current target
    size.
  • active_count                 — property, how many workers are RIGHT
    NOW executing a submitted task (not merely alive-and-idle).

Persistent workers, not a fresh ThreadPoolExecutor per call
─────────────────────────────────────────────────────────────
This is the entire point of Phase 1: sync_ops.py currently opens a brand
new `ThreadPoolExecutor(max_workers=5)` (5 raw OS threads) for every
single file it uploads, and apply_ops.py currently opens one raw,
completely unbounded `threading.Thread` per file with no ceiling at
all. Both mean the number of live OS threads scales with the number of
files in flight, not with any gate's derived concurrency limit.
ElasticWorkerPool instead starts N long-lived worker threads once
(N = the pool's current_limit) and keeps them alive across many
submit() calls, pulling work off an internal queue — the same shape as
a stdlib ThreadPoolExecutor, except the pool's SIZE is a live,
resizable property driven every 5s by throttle_monitor.py's tick
(Section 1G, a later session), not a constructor-time constant.

Two independent gating surfaces, on purpose
─────────────────────────────────────────────
This class deliberately exposes two different ways to bound
concurrency through it, because Phase 1 has to support BOTH during its
own rollout:

  1. submit()-based dispatch — the real, final Phase 1 mechanism. A
     caller hands over a callable; one of the pool's own persistent
     workers runs it. Concurrency is bounded structurally (only
     current_limit workers exist to pull from the queue), so submit()
     itself never blocks the caller.

  2. acquire() / release() / `with pool:` — a threading.Semaphore-
     compatible surface, backed by the SAME target limit, kept ONLY so
     that Sections 1C and 1D can swap TRANSFER_SEMAPHORE's and
     LARGE_PAYLOAD_SEMAPHORE's internals over to an ElasticWorkerPool
     instance without also having to rewrite sync_ops.py in the same
     session (sync_ops.py still does `with transfer_pool:` around its
     own, separately-managed ThreadPoolExecutor until Section 1E
     rewires it to call submit() instead; apply_ops.py needs no such
     shim since it never used a semaphore at all — Section 1F wires it
     straight to submit()). This is the "compatibility shim" the guide
     explicitly asks 1C to decide on and document — see state.py's
     Section 1C/1D block for that decision. [STALE CLAIM, CORRECTED
     post-1F] This surface was expected to become dead code once
     Section 1E landed — 1E has since landed, sync_ops.py no longer has
     a `with transfer_pool:` call site anywhere, so this surface IS now
     dead code, exactly as predicted. It has not yet been deleted (see
     state.py's own Section 1C block for the up-to-date note on this)
     — tracked as cleanup, not urgent, since leaving unused code in
     place is a smell, not a bug.

  A resize() call moves BOTH surfaces together — the persistent worker
  count AND the semaphore-style gate's permit count — so whichever
  surface a given call site happens to be using during the Phase 1
  rollout window, it sees the same live limit.

Grow/shrink semantics — worker badges (Stage 6, task 4)
─────────────────────────────────────────────────────────
Every persistent worker holds a BADGE: a number from 1 up to the pool's
current_limit (always the lowest free number when the worker starts).
current_limit is the highest badge allowed to start new work. Badges
are dynamic, not a fixed 1..8: the range always follows current_limit.

Each worker checks its own badge in the corridor. The check and the
taking of the next task are ONE step under the pool's lock: a worker
whose badge is above current_limit can therefore never take a task. It
frees its badge, unregisters from the thread registry and exits. A task
a worker is already running is never cut off: the worker finishes it
first, then leaves. Idle workers wait on a Condition tied to that same
lock; resize() wakes them all, so an idle shrink takes effect at once
(no timer to wait out — an earlier draft polled every 0.2 s and let
surplus idle workers grab new work in that window, which
tests/test_worker_pool.py caught).

Why not a "shutdown" message on the work queue: it waits behind every
task queued ahead of it, so under a backlog no worker ever saw it and
a shrink did nothing until the backlog was gone (proved by
tests/test_worker_pool_shrink_under_backlog.py). The badge rule reads
the limit directly, so it does not depend on queue order. The pending
tasks live in a deque guarded by the same lock (FIFO, unbounded).

  • Growing (new_limit > current): under the lock, start one worker
    for every badge 1..new_limit that has no live worker. A surplus
    worker that is still finishing a task and whose badge becomes legal
    again simply keeps working — nothing is hired twice. The legacy
    gate's permits are released immediately.
  • Shrinking (new_limit < current): resize() only lowers current_limit
    and returns at once (throttle_monitor.py's tick loop calls resize()
    directly — see Section 1G — and a tick that stalls waiting for a
    slow in-flight transfer would stall fleet lease/cooldown checks
    right along with it, exactly the failure
    resize_transfer_semaphore()'s own docstring calls out). Workers
    retire themselves as described above. The ONLY work left for a
    short-lived daemon thread is absorbing the legacy gate's permits
    (blocking until enough `with pool:` holders release, same "absorb"
    behavior as state.py's existing resize functions); that thread
    does not touch workers.
  • Never resizes to 0 or fewer — same rule, same reason, as
    resize_transfer_semaphore(): a fully-starved pool would
    permanently stall every future submit()/acquire(), which is worse
    than temporarily running at 1.
"""
import collections
import threading
import time

import debug_logger as log
from .thread_registry import ThreadRegistry, REGISTRY as _DEFAULT_REGISTRY

# Safety net only, NOT the shrink mechanism: an idle worker re-checks
# the lock-protected state at least this often even if a wake-up were
# ever missed (a stuck pool is a worse failure than one extra wakeup per
# second). Shrink, grow and submit all wake workers explicitly.
_SAFETY_WAKE_SECONDS = 1.0


class ElasticWorkerPool:
    """A persistent, resizable pool of worker threads, registered with
    a sync_engine.thread_registry.ThreadRegistry.

    Args:
        name: pool name, used for worker thread names, log lines, and
            the pool_name every worker is registered under in the
            registry (e.g. "TRANSFER_SEMAPHORE", "download_pool").
        initial_limit: starting worker/permit count. Must be >= 1 —
            "never start optimistic" (same philosophy gate.Gate.
            current_limit and LARGE_PAYLOAD_SEMAPHORE's own initial-1
            judgment call already use — see state.py).
        registry: optional ThreadRegistry instance to register workers
            with. Defaults to the shared, process-wide
            thread_registry.REGISTRY. Unit tests pass their own
            instance to avoid cross-test pollution of the shared one.
    """

    def __init__(self, name: str, initial_limit: int, registry: ThreadRegistry = None):
        initial_limit = int(initial_limit)
        if initial_limit < 1:
            raise ValueError(
                f"ElasticWorkerPool({name!r}): initial_limit must be >= 1, "
                f"got {initial_limit} — a pool never starts at 0 permits/workers"
            )
        self.name = name
        self._registry = registry if registry is not None else _DEFAULT_REGISTRY

        # Pending tasks (FIFO) and the lock that guards them, the limit
        # and the badge table. The Condition shares that same lock, so
        # "is my badge still legal?" and "take the next task" are one
        # atomic step for a worker.
        self._tasks = collections.deque()
        self._resize_lock = threading.Lock()
        self._cond = threading.Condition(self._resize_lock)
        self._current_limit = initial_limit
        # badge number -> registry handle_id of the live worker holding
        # it. Guarded by _resize_lock (same lock as _current_limit, so
        # "decide to leave" and "grow" can never interleave).
        self._badges = {}

        # Shutdown state (task 6A), guarded by _resize_lock like the
        # limit and the badges. _closed: submit() refuses new work.
        # _retire: every worker leaves at its next loop top.
        self._closed = False
        self._retire = False
        self._refused = 0

        # Semaphore-compatible legacy gate (acquire/release/`with:`) —
        # see module docstring, "Two independent gating surfaces".
        self._gate = threading.Semaphore(initial_limit)

        # active_count tracks workers currently EXECUTING a submitted
        # task, distinct from the registry's "alive" bookkeeping — see
        # thread_registry.py's module docstring, JUDGMENT CALL, for why
        # these are deliberately two different counters.
        self._active_lock = threading.Lock()
        self._active_count = 0

        with self._resize_lock:
            for badge in range(1, initial_limit + 1):
                self._spawn_worker(badge)
        log.info(f"[{self.name}] ElasticWorkerPool started with "
                 f"{initial_limit} persistent worker(s)")

    # ── persistent worker lifecycle ─────────────────────────────────

    def _spawn_worker(self, badge: int) -> None:
        """Start one persistent worker holding `badge`. Caller must hold
        _resize_lock (or be __init__ before any worker exists)."""
        state = {}

        def _run():
            handle_id = state["handle_id"]
            while True:
                with self._cond:
                    while True:
                        if badge > self._current_limit or self._retire:
                            # Surplus: free the badge and leave. If work
                            # is waiting, pass the wake-up on so an
                            # eligible worker picks it up.
                            leaving = True
                            self._badges.pop(badge, None)
                            limit_now = self._current_limit
                            if self._tasks:
                                self._cond.notify()
                            break
                        if self._tasks:
                            leaving = False
                            item = self._tasks.popleft()
                            # Counted inside the same lock hold as the pop,
                            # so wait_idle() can never see "queue empty and
                            # nothing running" while a task is in hand.
                            with self._active_lock:
                                self._active_count += 1
                            break
                        self._cond.wait(timeout=_SAFETY_WAKE_SECONDS)
                if leaving:
                    self._registry.unregister(handle_id)
                    log.debug(f"[{self.name}] worker {handle_id} (badge "
                              f"{badge}) left: limit is {limit_now}")
                    return
                fn, args, kwargs = item
                try:
                    fn(*args, **kwargs)
                except Exception as e:
                    log.error(f"[{self.name}] worker {handle_id} task raised: {e}",
                              exc_info=True)
                finally:
                    with self._active_lock:
                        self._active_count -= 1

        t = threading.Thread(target=_run, name=f"{self.name}-worker", daemon=True)
        state["handle_id"] = self._registry.register(t, self.name)
        self._badges[badge] = state["handle_id"]
        t.start()

    # ── fixed-shape public API ──────────────────────────────────────

    def submit(self, fn, *args, **kwargs) -> bool:
        """Enqueue fn(*args, **kwargs) to run on the next available
        persistent worker. Never blocks the caller for long (only the
        pool's short internal lock) — the queue is
        unbounded (bounding it would just move the concurrency problem
        from "raw thread per file" to "raw queued-item per file", the
        same unbounded-growth issue this whole phase exists to close,
        just one layer removed).

        Returns True when the task was queued. Returns False when the
        pool has been closed for shutdown (task 6A): the task is NOT
        queued and the caller must clean up and record it. Existing
        callers ignore the return value, which is unchanged for an open
        pool apart from the True.
        """
        with self._cond:
            if self._closed:
                self._refused += 1
                return False
            self._tasks.append((fn, args, kwargs))
            self._cond.notify()
            return True

    def resize(self, new_limit: int) -> int:
        """Grow or shrink the pool's target worker/permit count. Grow
        starts the missing workers immediately; shrink only lowers the
        limit, wakes the workers and returns right away — each surplus
        worker leaves at once if idle, or after its current task (see module docstring, "worker badges").
        Returns the new current_limit (which — for a shrink — is the new
        TARGET, not proof that the surplus workers have exited yet; same
        "returns the new lane count" contract as
        resize_transfer_semaphore()).
        """
        new_limit = max(1, int(new_limit))
        with self._resize_lock:
            delta = new_limit - self._current_limit
            self._current_limit = new_limit
            if delta > 0:
                for _ in range(delta):
                    self._gate.release()
                spawned = 0
                for badge in range(1, new_limit + 1):
                    if badge not in self._badges and not self._retire:
                        self._spawn_worker(badge)
                        spawned += 1
                log.debug(f"[{self.name}] resize: {new_limit - delta} -> "
                          f"{new_limit} (+{delta}, started {spawned} "
                          f"worker(s) for free badges)")
            elif delta < 0:
                shrink_by = -delta

                # Legacy gate only: absorb the excess permits. Workers
                # are NOT touched here — they retire themselves by badge.
                def _absorb_gate(n):
                    for _ in range(n):
                        self._gate.acquire()
                    log.debug(f"[{self.name}] resize: absorbed {n} legacy "
                              f"gate permit(s) (shrink to {new_limit})")

                threading.Thread(target=_absorb_gate, args=(shrink_by,),
                                  name=f"{self.name}-shrink", daemon=True).start()
                log.debug(f"[{self.name}] resize: {new_limit + shrink_by} -> "
                          f"{new_limit} (-{shrink_by}; surplus workers leave "
                          f"after their current task)")
            else:
                log.debug(f"[{self.name}] resize: no change ({new_limit})")
            self._cond.notify_all()
        return self._current_limit

    # ── shutdown, drain and reopen (task 6A) ────────────────────────

    def close(self, drop_queued: bool = False) -> list:
        """Stop accepting new work: submit() returns False from now on.
        Running tasks are not touched. With drop_queued the tasks that
        have not started are removed and returned as (fn, args, kwargs)
        tuples so the caller can record them; otherwise they stay
        queued and still run."""
        with self._cond:
            self._closed = True
            dropped = []
            if drop_queued:
                dropped = list(self._tasks)
                self._tasks.clear()
            self._cond.notify_all()
        return dropped

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def refused_count(self) -> int:
        return self._refused

    @property
    def queued_count(self) -> int:
        with self._cond:
            return len(self._tasks)

    @property
    def worker_count(self) -> int:
        with self._cond:
            return len(self._badges)

    def wait_idle(self, timeout=None, poll: float = 0.02) -> bool:
        """Wait until nothing is queued and nothing is running. Returns
        True when idle, False when timeout seconds passed first (None
        waits as long as it takes). Polls, so it adds no work to the
        transfer path."""
        end = None if timeout is None else time.monotonic() + timeout
        while True:
            with self._cond:
                queued = len(self._tasks)
            if queued == 0 and self.active_count == 0:
                return True
            if end is not None and time.monotonic() >= end:
                return False
            time.sleep(poll)

    def shutdown(self, deadline_s=None, drop_queued: bool = True,
                 grace_s: float = 2.0) -> dict:
        """Close the pool, wait for running work up to deadline_s (None
        waits as long as it takes), then retire the workers.

        A thread cannot be killed: a task still running after the
        deadline keeps its worker until the task returns, and is
        reported as still_running. Queued tasks that never started are
        returned in the report (dropped_tasks). Safe to call twice.
        reopen() undoes it."""
        t0 = time.monotonic()
        dropped = self.close(drop_queued=drop_queued)
        finished = self.wait_idle(deadline_s)
        if not finished:
            dropped += self.close(drop_queued=True)
        still_running = self.active_count
        with self._cond:
            self._retire = True
            self._cond.notify_all()
        end = time.monotonic() + grace_s
        while time.monotonic() < end:
            with self._cond:
                if len(self._badges) <= self.active_count:
                    break
            time.sleep(0.02)
        with self._cond:
            left = len(self._badges)
        report = {
            "pool": self.name,
            "finished": finished,
            "dropped": len(dropped),
            "dropped_tasks": dropped,
            "still_running": still_running,
            "workers_left": left,
            "elapsed_s": round(time.monotonic() - t0, 3),
        }
        lvl = log.info if (finished and not dropped and not still_running) else log.warning
        lvl(f"[{self.name}] shutdown: finished={finished} dropped={len(dropped)} "
            f"still_running={still_running} workers_left={left} "
            f"in {report['elapsed_s']}s")
        return report

    def reopen(self) -> None:
        """Undo close()/shutdown(): accept work again and start the
        workers that are missing up to the current limit. A straggler
        that is still finishing an old task simply stays as a normal
        worker. Does nothing harmful on a pool that was never closed."""
        with self._cond:
            self._closed = False
            self._retire = False
            for badge in range(1, self._current_limit + 1):
                if badge not in self._badges:
                    self._spawn_worker(badge)
            self._cond.notify_all()
        log.info(f"[{self.name}] reopened with limit {self._current_limit}")

    @property
    def current_limit(self) -> int:
        return self._current_limit

    @property
    def active_count(self) -> int:
        with self._active_lock:
            return self._active_count

    # ── legacy semaphore-compatible surface (see module docstring) ──

    def acquire(self) -> None:
        self._gate.acquire()

    def release(self) -> None:
        self._gate.release()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.release()
        return False

    @property
    def _value(self):
        """Read-only forwarding to the legacy gate's current permit count
        (threading.Semaphore._value — a CPython implementation detail,
        not part of the documented stdlib API). Exists ONLY because
        pre-Phase-1 tests (e.g. tests/test_throttle_monitor_section6b.py's
        test_probe_does_not_touch_transfer_semaphore) read
        state.TRANSFER_SEMAPHORE._value directly to assert a permit
        wasn't silently acquired/released — those tests predate Phase 1
        and were not in scope for this session to rewrite. Same
        compatibility-shim spirit as acquire()/release()/`with:` above:
        expected to go away once nothing depends on TRANSFER_SEMAPHORE/
        LARGE_PAYLOAD_SEMAPHORE behaving like a bare threading.Semaphore
        at all.
        """
        return self._gate._value
