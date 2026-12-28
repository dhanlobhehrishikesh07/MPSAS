> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS — Section 7F Developer Guide**

*Elastic Worker Pool Surgery — Replacing Thread-Per-File Dispatch with
Bounded, Persistent Workers*

Companion to MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx
(gate.bdp_lanes(), the lane-count math this pool is sized by),
MPSAS_Section4_Split_Developer_Guide.docx (throttle_monitor.py, 4A.2's
“wire Gate 4's derived value into the real thread pool”),
MPSAS_Section7_Real_Hardware_Verification_Checklist_FILLED.docx (Test
\#2's open watcher race — unaffected by this guide, tracked separately),
and the concurrency-fix proposal that introduced
sync_engine/thread_registry.py (not yet in this codebase — see the
dependency note below). Traced against the actual v25.6C / v25.7E code
tree in MPSAS_v25_7E_concurrency_fix.zip, not the generic proposal in
the abstract.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>A dependency note before you start — read this
first</strong></p>
<p>This sub-section touches sync_engine/sync_ops.py,
sync_engine/apply_ops.py, sync_engine/state.py, and
sync_engine/throttle_monitor.py. It adds a new module,
sync_engine/worker_pool.py, and depends on
sync_engine/thread_registry.py existing first — that module does not
exist in this codebase yet (grep confirms it). Land thread_registry.py
before starting 7F.2 below; ElasticWorkerPool's persistent workers
register through it exactly the way janitor.py/reconciliation.py already
do, per the concurrency-fix proposal's own Category A pattern. Do not
hand-roll a second, parallel thread-tracking mechanism inside
worker_pool.py — one registry, every thread.</p></td>
</tr>
</tbody>
</table>

7F.1 — What is actually broken in this codebase, today

Confirmed directly against the v25.6C / v25.7E tree (not assumed from
the generic proposal):

- sync_ops.py:81 — sync_create_file() spawns a raw
  threading.Thread(name=f"Upload-{file_uuid\[:8\]}") per file the moment
  a burst lands, before TRANSFER_SEMAPHORE / LARGE_PAYLOAD_SEMAPHORE is
  ever touched. The acquire happens deep inside \_upload_file_chunks()
  (state.py's transfer_pool, chosen by config.is_huge_payload()), i.e.
  after the OS thread already exists.

- apply_ops.py:232 — the receiver-side mirror,
  threading.Thread(name=f"Download-{file_uuid\[:8\]}"), spawned per
  incoming file from the Transfer-entry handler.

- state.py:96–129 / 172–219 — resize_transfer_semaphore() and
  resize_large_payload_semaphore() each spawn their own short-lived
  “LaneShrink” / “LargePayloadLaneShrink” background thread every time a
  shrink needs to absorb permits — a second source of untracked,
  fire-and-forget threads layered on top of the first.

- throttle_monitor.py:954 and :964 — \_run_tick() calls
  resize_transfer_semaphore(get_gate4_limit()) and
  resize_large_payload_semaphore(large_target) every tick. This is the
  exact pair of call sites this guide's migration map (7F.4) rewires.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>A finding worth flagging on its own — the two sides are
not symmetric today</strong></p>
<p>apply_ops.py never imports TRANSFER_SEMAPHORE or
LARGE_PAYLOAD_SEMAPHORE at all (confirmed by grep — zero hits). The only
receiver-side throttle in apply_ops.py is
socket_counter/socket_lock/BATCH_LIMIT (line ~59), which rotates Drive
API sockets every 200 chunks — it is not a concurrency gate and was
never meant to be one. Concretely: every Download-* thread today runs
fully ungated. A receive-side burst creates as many concurrent download
threads as there are incoming files, full stop — there is currently no
equivalent of the small-file-burst floor problem (5B-ii) on this side
because there was never a gate here to floor in the first place. This
makes the download path the more urgent half of this surgery, not an
afterthought mirror of the upload fix.</p></td>
</tr>
</tbody>
</table>

7F.2 — Root cause, restated precisely

Walk the upload path exactly as it exists in sync_ops.py today, for a
2,000-file burst:

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p>sync_ops.py:sync_create_file()</p>
<p>for each of 2,000 files -&gt;</p>
<p>threading.Thread(target=_upload_file_chunks, ...).start() # OS thread
NOW</p>
<p>(inside _upload_file_chunks, sync_ops.py:~114-132):</p>
<p>transfer_pool = LARGE_PAYLOAD_SEMAPHORE if huge else
TRANSFER_SEMAPHORE</p>
<p>with transfer_pool: # &lt;- acquired HERE, deep inside</p>
<p>with ThreadPoolExecutor(max_workers=5) as executor: # per-file,
rebuilt</p>
<p>...</p></td>
</tr>
</tbody>
</table>

2,000 real OS threads exist immediately; whichever ~1,950 don't get an
early permit just sit blocked on Semaphore.acquire(). Three concrete
costs follow directly from this, all confirmed against this codebase's
own structure rather than asserted generically:

- Wake order is OS-scheduler order, not gate-decided order —
  gate.get_gate4_limit() controls how many permits exist, never which of
  the blocked threads gets the next one.

- bdp_lanes()'s own input is contaminated. 5B-ii's fix derives lane
  count from each Gate's rolling p95 completion latency (gate.py). If
  that latency includes queueing time behind 1,950 other blocked
  threads, the derived lane count is reacting to scheduler noise, not
  the real network/disk condition it's supposed to measure — this
  surgery is a prerequisite for 5B-ii's own accuracy claim holding up
  under real burst load, not a separate concern.

- \_upload_file_chunks()/\_download_file_chunks() themselves are
  untouched by any of this — the bug is entirely in how they get
  invoked, not in what they do once running.

7F.3 — The fix: sync_engine/worker_pool.py

A small, fixed-but-resizable number of persistent workers pull tasks
from a queue. The gate's derived lane count becomes the literal worker
count — not a permit count that thousands of pre-spawned threads compete
over. No threading.Semaphore is needed at this layer at all; resizing
the pool is resizing lanes.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p>"""</p>
<p>sync_engine.worker_pool</p>
<p>───────────────────</p>
<p>Replaces ‘spawn a raw OS thread per file, let it block on
TRANSFER_SEMAPHORE</p>
<p>or LARGE_PAYLOAD_SEMAPHORE’ with a small, fixed pool of persistent
workers</p>
<p>pulling from a queue. Companion to gate.bdp_lanes() (5B-ii): that
guide</p>
<p>fixes HOW MANY lanes should exist; this module is what a lane
actually</p>
<p>IS from now on — a persistent worker, not a semaphore permit.</p>
<p>"""</p>
<p>import queue</p>
<p>import threading</p>
<p>import time</p>
<p>import debug_logger as log</p>
<p>from . import thread_registry</p>
<p>_RETIRE = object() # sentinel: tells exactly one idle worker to
exit</p>
<p>class ElasticWorkerPool:</p>
<p>def __init__(self, name: str, initial_workers: int, task_runner):</p>
<p>"""task_runner is the EXISTING file-level function</p>
<p>(_upload_file_chunks / _download_file_chunks), unchanged —</p>
<p>this pool only changes how it gets invoked."""</p>
<p>self.name = name</p>
<p>self._task_runner = task_runner</p>
<p>self._queue: "queue.Queue" = queue.Queue()</p>
<p>self._lock = threading.Lock()</p>
<p>self._worker_count = 0</p>
<p>self._in_flight = 0</p>
<p>self._in_flight_lock = threading.Lock()</p>
<p>self._stop_event = threading.Event()</p>
<p>self.resize(initial_workers)</p>
<p>def submit(self, *args):</p>
<p>self._queue.put(args)</p>
<p>log.debug(f"[WorkerPool:{self.name}] queued
(depth={self._queue.qsize()})")</p>
<p>def _worker_loop(self):</p>
<p>while not self._stop_event.is_set():</p>
<p>try:</p>
<p>item = self._queue.get(timeout=1.0)</p>
<p>except queue.Empty:</p>
<p>continue</p>
<p>if item is _RETIRE:</p>
<p>log.debug(f"[WorkerPool:{self.name}] worker retiring")</p>
<p>return</p>
<p>with self._in_flight_lock:</p>
<p>self._in_flight += 1</p>
<p>try:</p>
<p>self._task_runner(*item)</p>
<p>except Exception as e:</p>
<p>log.error(f"[WorkerPool:{self.name}] task raised: {e}",
exc_info=True)</p>
<p>finally:</p>
<p>with self._in_flight_lock:</p>
<p>self._in_flight -= 1</p>
<p>self._queue.task_done()</p>
<p>def resize(self, new_count: int):</p>
<p>"""Replaces resize_transfer_semaphore() / resize_large_payload_</p>
<p>semaphore() as the function throttle_monitor.py's tick calls."""</p>
<p>new_count = max(1, int(new_count)) # never resize to 0 workers</p>
<p>with self._lock:</p>
<p>delta = new_count - self._worker_count</p>
<p>if delta &gt; 0:</p>
<p>for i in range(delta):</p>
<p>thread_registry.spawn(</p>
<p>target=self._worker_loop,</p>
<p>name=f"{self.name}-worker-{self._worker_count+i}",</p>
<p>kind=thread_registry.Kind.PERSISTENT,</p>
<p>group=self.name, stop_event=self._stop_event,</p>
<p>)</p>
<p>log.info(f"[WorkerPool:{self.name}] grew {self._worker_count} -&gt;
{new_count}")</p>
<p>elif delta &lt; 0:</p>
<p>for _ in range(-delta):</p>
<p>self._queue.put(_RETIRE) # graceful: finishes current task first</p>
<p>log.info(f"[WorkerPool:{self.name}] shrinking {self._worker_count}
-&gt; "</p>
<p>f"{new_count} (retire signals queued)")</p>
<p>self._worker_count = new_count</p>
<p>def in_flight(self) -&gt; int:</p>
<p>with self._in_flight_lock:</p>
<p>return self._in_flight</p>
<p>def queue_depth(self) -&gt; int:</p>
<p>return self._queue.qsize()</p>
<p>def shutdown(self, drain_deadline_s: float) -&gt; bool:</p>
<p>self._stop_event.set()</p>
<p>start = time.time()</p>
<p>while self.in_flight() &gt; 0 and time.time() - start &lt;
drain_deadline_s:</p>
<p>time.sleep(0.2)</p>
<p>return self.in_flight() == 0</p></td>
</tr>
</tbody>
</table>

Nothing about \_upload_file_chunks()/\_download_file_chunks() changes —
same args, same return, same exception behavior. The only new coupling
is the finally: block each task_runner call already sits inside, which
the pool provides for free (see 7F.4).

7F.4 — Exact migration map for this codebase

Every row below is a real file/line in the v25.6C / v25.7E tree, not a
hypothetical call site.

| **Today (v25.6C / v25.7E)**                                                                                  | **After this surgery**                                                                                                                                                                                                                                           |
|--------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| state.py:68–70 TRANSFER_SEMAPHORE = threading.Semaphore(DYNAMIC_MAX_LANES)                                   | Delete. Replaced by: upload_pool = ElasticWorkerPool("upload", DYNAMIC_MAX_LANES, \_upload_file_chunks) created in sync_ops.py, imported wherever state.py's semaphore used to be imported from.                                                                 |
| state.py:96–129 resize_transfer_semaphore() + its LaneShrink background thread                               | Delete entirely. upload_pool.resize(n) replaces it — no background-absorb thread needed; shrinking is poison-pills on the queue, always non-blocking from the caller's side.                                                                                     |
| state.py:172 LARGE_PAYLOAD_SEMAPHORE = threading.Semaphore(1)                                                | Delete. Replaced by: large_pool = ElasticWorkerPool("large_upload", 1, \_upload_file_chunks) same task_runner as upload_pool — it's the same function, just a second pool sized independently, mirroring 5C-i's own “two independent pools, one function” shape. |
| state.py:186–219 resize_large_payload_semaphore() + LargePayloadLaneShrink thread                            | Delete entirely, same reasoning as the row above.                                                                                                                                                                                                                |
| sync_ops.py:81 threading.Thread(target=\_upload_file_chunks, name=f"Upload-{file_uuid\[:8\]}").start()       | (large_pool if config.is_huge_payload(total_chunks) else upload_pool).submit(project, file_uuid, local_path, total_chunks, meta, path_key) Routing logic (is_huge_payload) is unchanged — only which pool.submit() replaces .start() changes.                    |
| sync_ops.py:114–132 \`with transfer_pool:\` acquire deep inside \_upload_file_chunks()                       | Delete the \`with transfer_pool:\` block. Concurrency is now the pool's worker count, decided before \_upload_file_chunks() is ever invoked — the function no longer needs to acquire anything itself.                                                           |
| apply_ops.py:232 threading.Thread(target=\_download_file_chunks, name=f"Download-{file_uuid\[:8\]}").start() | download_pool.submit(project, file_uuid, local_path, file_meta\["total_chunks"\], file_meta\["checksum"\], gsid, meta) NEW pool — see 7F.5, since no gate existed on this path before.                                                                           |
| throttle_monitor.py:954 resize_transfer_semaphore(get_gate4_limit())                                         | upload_pool.resize(get_gate4_limit())                                                                                                                                                                                                                            |
| throttle_monitor.py:964 resize_large_payload_semaphore(large_target)                                         | large_pool.resize(large_target)                                                                                                                                                                                                                                  |

Chunk-level pools (ThreadPoolExecutor(max_workers=5) at sync_ops.py:194
and apply_ops.py:555) are out of scope for this migration. Both already
self-join via \`with ... as executor: as_completed(...)\` and block the
caller until every chunk finishes — no correctness issue. Rebuilding one
per file does cost construction/teardown overhead; sizing a shared,
second-tier chunk pool at worker_count × 5 is worth doing later but is
not required for this guide's fix to be correct, and is called out as
future work in 7F.7, not bundled in here.

7F.5 — download_pool is new infrastructure, not a mirror

Because apply_ops.py never had a concurrency gate (7F.1), download_pool
needs an initial sizing decision this guide has to make explicitly
rather than copy from an existing value.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>JUDGMENT CALL — initial download_pool sizing</strong></p>
<p>Start download_pool at the same value throttle_monitor.py derives for
upload_pool each tick (get_gate4_limit()), rather than inventing a
second, independent gate derivation for this release. Rationale: the
sender and receiver are the same class of reference hardware in every
checklist run so far (Section 7's sign-off table), so upload_pool's
admission-derived ceiling is a reasonable proxy until real hardware data
says otherwise. Do not leave download_pool unsized (defaulting to
DYNAMIC_MAX_LANES forever) — that silently reintroduces an ungated
receiver path with a fixed number instead of a live one, which is the
same class of bug 5B-ii's guide already closed on the sender side. A
dedicated receiver-side Gate (its own AIMD instance, its own
calibration) is the correct long-term fix and is flagged as follow-up
work for whichever sub-section takes up Section 8, not shipped
here.</p></td>
</tr>
</tbody>
</table>

Wiring: throttle_monitor.py's tick, immediately after the two rows in
7F.4's table, gains one more line:
download_pool.resize(get_gate4_limit()). No new Gate object, no new
calibration step — this release reuses the existing derivation, per the
judgment call above.

7F.6 — Relationship to thread_registry.py and gate.bdp_lanes()

This guide sits between two other pieces of work in this codebase and
changes neither of their contracts:

- thread_registry.py (prerequisite, not yet built — see the dependency
  note) is the substrate ElasticWorkerPool's persistent workers register
  through. worker_pool.py does not reimplement thread tracking — it
  calls thread_registry.spawn()/Kind.PERSISTENT the same way janitor.py
  and reconciliation.py already do. Once this guide ships,
  thread_registry's per-file churn drops sharply: instead of one
  registry entry per file (thousands per burst), you get one entry per
  pool worker (a small, stable number that only changes on resize).

- gate.bdp_lanes() (5B-ii, already shipped) is untouched — it still
  derives the lane count. This guide only changes what a lane count
  becomes when applied: a persistent worker instead of a semaphore
  permit. As a direct side effect, bdp_lanes()'s own p95 input gets
  cleaner once thread-scheduling wait time stops leaking into completion
  latency — this guide makes that formula's output more trustworthy, it
  does not modify the formula itself.

7F.7 — Verification this guide's own bar requires before it ships

Per 5B-ii's own standard (“throughput passing is not sufficient evidence
of correctness on its own”), applied here:

- Re-run the existing 8-test protocol (Section 4B /
  tests/test_throttle_monitor_section4b.py) against this change,
  unchanged pass conditions — this is a dispatch-layer change, not a
  throughput-target change.

- New resize-under-load test: grow and shrink both pools mid-burst;
  confirm zero files dropped, zero double-processing, and in_flight()
  never goes negative or drifts from the true executing count.

- New download-side baseline: because download_pool is new gated
  infrastructure (7F.5), it needs its own first-ever real-hardware
  throughput/success-rate/checksum run — there is no prior number to
  regress against, so this is a baseline capture, not a re-verification.

- p95 latency, before/after comparison: the concrete test of the
  “cleaner bdp_lanes() signal” claim in 7F.6 — does completion-latency
  variance actually drop once thread-scheduling noise is removed, on the
  same reference hardware Section 7's checklist already used.

- Chunk-level ThreadPoolExecutor pools (sync_ops.py:194,
  apply_ops.py:555) are unchanged by this guide — no new test needed for
  them here; they're covered if/when the shared chunk-pool follow-up
  (7F.4's closing note) is taken up.

7F.8 — Cautions specific to this fix (add to the consolidated caution
reference in 5F)

- Never acquire a permit/gate deep inside the per-file task function
  again — the whole point of this surgery is that concurrency is decided
  before task_runner is ever called, not inside it. A future contributor
  adding a new transfer type must call an ElasticWorkerPool, never
  threading.Thread(...).start() directly. (7F.2–7F.3)

- One task_runner per pool, and task_runner's signature is sacred —
  changing \_upload_file_chunks()/\_download_file_chunks()'s signature
  means updating the pool's .submit() call site, and nowhere else; do
  not let a future change quietly diverge the two.

- A resizable pool is not optional infrastructure for a new transfer
  path — do not ship a receiver-side (or any future) transfer type on a
  bare, ungated thread the way apply_ops.py's Download-\* threads have
  been running until this guide. (7F.1, 7F.5)

- download_pool's initial sizing (7F.5) is a stated judgment call, not a
  derived value — revisit it the moment real-hardware data justifies a
  dedicated receiver-side Gate; do not let “mirrors upload_pool for now”
  silently become permanent by default.

- Never resize a pool to 0 workers — same “floor at 1 for forward
  progress” rule 5B-ii and Section 4A already established for the
  semaphores this guide replaces.

Deliverable

sync_engine/worker_pool.py exists, exposing ElasticWorkerPool.
TRANSFER_SEMAPHORE, LARGE_PAYLOAD_SEMAPHORE,
resize_transfer_semaphore(), resize_large_payload_semaphore(), and their
LaneShrink/LargePayloadLaneShrink background threads are removed from
state.py. sync_ops.py dispatches uploads via
upload_pool.submit()/large_pool.submit() instead of
threading.Thread(...).start(); apply_ops.py dispatches downloads via a
new, gated download_pool.submit() instead of an ungated thread spawn.
throttle_monitor.py's tick resizes all three pools (upload_pool,
large_pool, download_pool) in place of the two semaphore-resize calls it
made before. \_upload_file_chunks()/\_download_file_chunks() are
unchanged. thread_registry.py is a landed prerequisite, not a parallel
effort. Verified per 7F.7 — 8/8 existing tests, a new resize-under-load
test, a new download-side baseline run, and a before/after p95
comparison — before this is considered closed.

Reference — chain this guide draws from

- MPSAS_Section5B-ii_BDP_Lane_Derivation_Developer_Guide.docx —
  gate.bdp_lanes(), the lane-count math each pool is sized by.

- MPSAS_Section4_Split_Developer_Guide.docx — 4A.2,
  throttle_monitor.py's original wiring of Gate 4 into
  TRANSFER_SEMAPHORE.

- MPSAS_Section7_Real_Hardware_Verification_Checklist_FILLED.docx — Test
  \#2's watcher race (separate, still open — unaffected by this guide).

- Concurrency-fix proposal (thread_registry.py, this chat) — the
  tracked-thread substrate this guide's persistent workers register
  through.

- Worker-pool surgery proposal (this chat) — the ElasticWorkerPool
  design this guide adapts against the real v25.6C / v25.7E source tree.

- CHANGES_v25.7E.md — confirms current shipped version context (v25.6C
  base, 7E's separate concurrent-write fix) this guide's migration map
  was traced against.
