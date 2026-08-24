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
    count. Grow is immediate; shrink absorbs in the background. Never
    resizes below 1 (same non-negotiable rule as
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

Grow/shrink semantics (mirrors state.resize_transfer_semaphore())
─────────────────────────────────────────────────────────────────
  • Growing (new_limit > current): spawn the new persistent worker
    thread(s) immediately AND release the matching semaphore permit(s)
    immediately — safe, non-blocking, available to the very next
    submit() or acquire().
  • Shrinking (new_limit < current): a shrink must never block the
    caller of resize() (throttle_monitor.py's tick loop calls resize()
    directly — see Section 1G — and a tick that stalls waiting for a
    slow in-flight transfer to finish would stall fleet lease/cooldown
    checks right along with it, exactly the failure
    resize_transfer_semaphore()'s own docstring already calls out).
    So shrinking happens on a short-lived daemon thread that (a)
    acquires the excess semaphore permits (blocking until enough
    `with pool:` holders release, same "absorb" behavior as
    state.py's existing resize functions) and (b) enqueues one
    _SHUTDOWN sentinel per excess worker — each idle worker picks up
    its sentinel in FIFO order (behind any real work already queued
    ahead of it) and exits cleanly, unregistering itself from the
    thread registry.
  • Never resizes to 0 or fewer — same rule, same reason, as
    resize_transfer_semaphore(): a fully-starved pool would
    permanently stall every future submit()/acquire(), which is worse
    than temporarily running at 1.
"""
import queue
import threading

import debug_logger as log
from .thread_registry import ThreadRegistry, REGISTRY as _DEFAULT_REGISTRY

# Sentinel placed on the internal queue to tell one idle persistent
# worker to exit. A plain object() (identity-compared) rather than
# e.g. None, since None could theoretically collide with a real,
# deliberately-queued no-op in future use — an object() sentinel can
# never collide with anything a caller passes to submit().
_SHUTDOWN = object()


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

        self._queue: queue.Queue = queue.Queue()
        self._resize_lock = threading.Lock()
        self._current_limit = initial_limit

        # Semaphore-compatible legacy gate (acquire/release/`with:`) —
        # see module docstring, "Two independent gating surfaces".
        self._gate = threading.Semaphore(initial_limit)

        # active_count tracks workers currently EXECUTING a submitted
        # task, distinct from the registry's "alive" bookkeeping — see
        # thread_registry.py's module docstring, JUDGMENT CALL, for why
        # these are deliberately two different counters.
        self._active_lock = threading.Lock()
        self._active_count = 0

        for _ in range(initial_limit):
            self._spawn_worker()
        log.info(f"[{self.name}] ElasticWorkerPool started with "
                 f"{initial_limit} persistent worker(s)")

    # ── persistent worker lifecycle ─────────────────────────────────

    def _spawn_worker(self) -> None:
        state = {}

        def _run():
            handle_id = state["handle_id"]
            while True:
                item = self._queue.get()
                if item is _SHUTDOWN:
                    self._registry.unregister(handle_id)
                    log.debug(f"[{self.name}] worker {handle_id} shut down "
                              f"(shrink complete)")
                    return
                fn, args, kwargs = item
                with self._active_lock:
                    self._active_count += 1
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
        t.start()

    # ── fixed-shape public API ──────────────────────────────────────

    def submit(self, fn, *args, **kwargs) -> None:
        """Enqueue fn(*args, **kwargs) to run on the next available
        persistent worker. Never blocks the caller — the queue is
        unbounded (bounding it would just move the concurrency problem
        from "raw thread per file" to "raw queued-item per file", the
        same unbounded-growth issue this whole phase exists to close,
        just one layer removed).
        """
        self._queue.put((fn, args, kwargs))

    def resize(self, new_limit: int) -> int:
        """Grow or shrink the pool's target worker/permit count. Grow
        is synchronous and immediate; shrink kicks off a background
        absorb and returns right away. Returns the new current_limit
        (which — for a shrink — is the new TARGET, not proof that the
        excess workers have exited yet; same "returns the new lane
        count" contract as resize_transfer_semaphore()).
        """
        new_limit = max(1, int(new_limit))
        with self._resize_lock:
            delta = new_limit - self._current_limit
            if delta > 0:
                for _ in range(delta):
                    self._gate.release()
                    self._spawn_worker()
                log.debug(f"[{self.name}] resize: {self._current_limit} -> "
                          f"{new_limit} (+{delta}, spawned immediately)")
            elif delta < 0:
                shrink_by = -delta

                def _shrink(n):
                    for _ in range(n):
                        self._gate.acquire()
                    for _ in range(n):
                        self._queue.put(_SHUTDOWN)
                    log.debug(f"[{self.name}] resize: absorbed {n} worker(s)/"
                              f"permit(s) in background (shrink to {new_limit} "
                              f"complete)")

                threading.Thread(target=_shrink, args=(shrink_by,),
                                  name=f"{self.name}-shrink", daemon=True).start()
                log.debug(f"[{self.name}] resize: {self._current_limit} -> "
                          f"{new_limit} (-{shrink_by}, absorbing in background — "
                          f"may lag until in-flight work/permits release)")
            else:
                log.debug(f"[{self.name}] resize: no change ({new_limit})")
            self._current_limit = new_limit
        return self._current_limit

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
