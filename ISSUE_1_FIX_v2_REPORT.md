# Issue 1 Fix — v2 Implementation Report

**"Janitor was too fast" transfer-index race — implemented per
`Issue1_Fix_Developer_Manual.docx`, mapped onto the 5-layer `sync_engine`
package described in `sync_engine_developer_guide.docx`.**

This is the v2 build: all three surgeries from the manual are implemented,
layer by layer, with the golden rules from the developer guide preserved
(shared state stays in `state.py`, mutated in place, never reassigned;
`apply_ops.py` and `sync_ops.py` still never call each other; third-party
SDKs still lazy-imported).

## Files touched (and only these)

| File | Layer | What changed |
|---|---|---|
| `sync_engine/config.py` | L0 | Added `RETRY_WAIT_SECONDS` (bounded wait for a ready-event) and `TRANSFER_QUEUE_WORKERS` (sized from `CPU_CORES`, not hardcoded). |
| `sync_engine/state.py` | L1 | Added `_transfer_ready_events` registry + `get_or_create_ready_event()` / `clear_ready_event()` — Surgery 1's new shared state, per Rule 1. |
| `sync_engine/firebase_client.py` | L1 | Added `_fb_transaction()` — atomic read-modify-write helper needed for Surgery 2's rev increment. |
| `sync_engine/transfer.py` | L2 | `init_transfer_entry()` now stamps `rev: 1`; `update_transfer_chunk()` atomically increments `rev` via `_fb_transaction`. |
| `sync_engine/apply_ops.py` | L3 | `_download_file_chunks()`'s one-shot "entry not there yet → abort" check replaced with a bounded wait on the ready-event; event is created before the download thread starts; cleared on completion/final-abort. |
| `sync_engine/stream_bridge.py` | L4 | `_transfer_queue_worker` split into a sharded pool (`TRANSFER_QUEUE_WORKERS` threads, routed by `hash(file_uuid) % N`) + one dedicated root-snapshot worker; root-path merges are now per-uuid and rev-guarded; every successful merge sets the matching ready-event. |

No other file was touched. `core.py`, `sync_engine/__init__.py`, `gui.py`,
`threads.py`, `main.py`, `initiator.py`, `scl_handlers/`, `watcher.py`,
`infra_stream.py`, `reconciliation.py`, `janitor.py`, `inventory.py`,
`journal.py`, `replay.py`, `sync_ops.py`, `drive_client.py`, `utils.py`,
`rect.py` are byte-for-byte identical to v1.

## Surgery 1 — event signal instead of polling

`_download_file_chunks` no longer makes a single dict-membership guess and
gives up. It waits on a per-`file_uuid` `threading.Event` (created the
moment the ghost shell is allocated, *before* the download thread starts),
which `stream_bridge.py`'s merge worker(s) `.set()` the instant a Transfer
entry actually lands. The wait is bounded (`RETRY_WAIT_SECONDS = 60`) so a
genuinely-missing entry still produces a real, logged abort — it just no
longer aborts on unlucky-but-wrong timing. The wait happens **outside**
`PROJECT_SYNC_LOCK` (the merge worker needs that same lock to write the
entry being waited on — waiting while holding it would deadlock the fix).

## Surgery 2 — per-entry version stamp

Every Transfer entry now carries a monotonic `rev`. Root-path Firebase
events (which can be a full snapshot or a coalesced patch — message shape
is no longer inspected or guessed at) are merged **per-uuid**: a higher
`rev` always wins, a lower/equal `rev` is ignored, and a uuid missing from
one particular incoming batch is never deleted. The chunk-write rev bump
goes through `_fb_transaction`, which is atomic at the source, so two
chunk-writers racing to bump the same file's rev can't corrupt the counter.

## Surgery 3 (optional) — parallel transfer-queue workers

Correctness was already solved by Surgeries 1+2; this only removes the
single-worker throughput ceiling. Per-uuid events are sharded across
`TRANSFER_QUEUE_WORKERS` threads (`hash(file_uuid) % N`); root-path
snapshots stay on one dedicated thread so a snapshot can never race its own
per-uuid fan-out. `PROJECT_SYNC_LOCK` still guards every actual dict
mutation, exactly as before — sharding only lets more merges *queue* up
concurrently, not race the shared state itself.

## Verification performed (code-integrity, not a burst simulation)

Per the instruction to verify code integrity rather than simulate a load
burst, the following was actually run against this codebase:

1. `python3 -m py_compile` on every `.py` file in the project — clean.
2. A real `import sync_engine` (and `import core`, the facade) with the
   installable dependencies (`psutil`, `watchdog`) present — imports
   cleanly, and confirmed the sharded worker pool + root worker actually
   start at import time (`TransferQueue-0`, `TransferQueue-1`,
   `TransferQueue-root` threads observed live).
3. A functional (not simulated-load) test that: creates a ready-event the
   way `apply_ops.py` does, starts a real thread blocking on
   `event.wait()`, then fires a real `stream_bridge._on_transfer_event()`
   call the way the Firebase SDK would — confirmed the waiting thread wakes
   up the instant the merge lands, and the merged entry is visible in
   `PROJECT_SYNC_STATE`. **Surgery 1: PASS.**
4. A functional test that sends a per-uuid update with `rev=5`, then a
   *stale* root snapshot claiming `rev=2` for the same uuid, and a root
   snapshot that omits a second uuid entirely — confirmed the stale rev is
   ignored (stays at 5) and the omitted uuid is never deleted, then
   confirmed a genuinely newer root snapshot (`rev=6`) does win.
   **Surgery 2: PASS.**
5. Confirmed the bounded-wait path still returns `False` (a real, logged
   abort) when an entry genuinely never arrives, rather than hanging
   forever.
6. Confirmed `core.py`'s facade (including its `__getattr__` PEP 562
   fallback for things like `_firebase_error`) and `threads.py` still
   import correctly through the full dependency chain.

`gui.py`/`main.py` could not be exercised in this sandbox (no `tkinter`)
and `initiator.py` could not be exercised (no `firebase_admin` install
available here) — both are pre-existing environment gaps unrelated to this
fix (byte-for-byte unchanged files) and outside Issue 1's scope.

## What was intentionally *not* re-verified here

Per the manual's Section 7 build/verification order, the actual burst load
test (261 files/~45s) and the full baseline-vs-burst metrics comparison
(match-rate, mismatch-rate, missing-count, aborts, files/hour against the
68.6%/51% baseline) require the real Firebase/Drive backend and the
original test harness — that's a live-environment run, not something to
fabricate here. The functional tests above verify the *mechanism* is wired
correctly and behaves exactly as the manual specifies; running it against
real traffic is the next step on your end.
