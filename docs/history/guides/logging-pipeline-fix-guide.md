> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

# MPSAS — GUI Logging Pipeline Fix
### Developer Guide & Implementation Manual
**Applies to:** `debug_logger.py`, `gui.py`
**Does NOT touch:** `sync_engine/*` (watcher, journal, transfer, apply_ops, inventory, reconciliation, state)
**Status:** Approved design, ready for implementation
**Prime directive:** Core sync engine throughput, accuracy, and success rate must never regress. If any change here risks that, stop and re-scope.

---

## 1. Problem Statement

During large burst syncs (bulk test datasets dropped in at once), the sender-side GUI freezes completely — window stops responding to clicks, tab switches, redraws — while the sync engine continues running underneath. The receiver-side GUI rarely freezes, and only under very large bursts.

Observed impact:
- GUI becomes unresponsive for the duration of the burst backlog.
- Files/hour throughput measurably dips during these windows, not just GUI smoothness.

---

## 2. Root Cause Analysis

### 2.1 The freeze itself
`gui.py :: _poll_log()` runs on the Tk main thread every 150ms:

```python
def _poll_log(self):
    try:
        while True:
            e = log.log_queue.get_nowait()
            self._append_log_entry(e["level"], e["msg"])
    except Exception:
        pass
    self.after(150, self._poll_log)
```

This drains `log_queue` **completely and unconditionally** on every tick. `log_queue` is intentionally unbounded (`queue.Queue(maxsize=0)`) so sync-engine threads are never blocked writing to it. During a burst, thousands of entries can accumulate between ticks. The next tick then processes all of them in one uninterrupted loop, each iteration calling `_append_log_entry()` which performs multiple Tk widget operations (`insert`, `index`, occasional bulk `delete`). This monopolizes the Tk event loop for the full duration of the backlog — that is the freeze.

### 2.2 Why sender freezes worse than receiver
Sender-side flow (watcher → journal write → mark-uploading → transfer → mark-complete → journal ack) emits more log lines per file than the receiver's apply path. More lines/file × burst size = bigger queue backlog on the sender, hence a longer freeze.

### 2.3 Why this also affects throughput, not just GUI smoothness
Two independent mechanisms, both real:

1. **GIL contention.** While the main thread is locked into rapid repeated Tk/Tcl calls, it repeatedly re-acquires the GIL between calls. Sync-engine worker threads (doing genuine Python-level work: state updates, journal serialization, path comparisons) get fewer scheduling opportunities during that window.
2. **Synchronous disk flush per log call, on the calling thread.** `logging.FileHandler` (via `StreamHandler.emit`) flushes to disk on *every single* `log.debug()`/`.info()` call — and this executes on whichever thread called it. Since `sync_engine/*` modules log directly on their own worker threads (watcher, journal, transfer, apply_ops, sync_ops), **every log line in those modules currently costs a blocking disk I/O operation on the sync engine's own hot path**, independent of the GUI entirely.

### 2.4 Corrected architecture understanding
Current behavior is **not** "RAM first, disk happens separately later." Every `logger.debug(...)` call fans out synchronously, on the caller's thread, to two handlers back-to-back:
- `FileHandler` → write + flush to disk (slow, blocking)
- `_QueueHandler` → enqueue to `log_queue` for the GUI (fast)

Both complete *before* the calling sync-engine thread is allowed to continue its real work.

---

## 3. Design Principles (non-negotiable, read before implementing anything below)

1. **P0 — Core sync engine is never touched.** No changes to `sync_engine/watcher.py`, `journal.py`, `transfer.py`, `apply_ops.py`, `sync_ops.py`, `inventory.py`, `reconciliation.py`, `state.py`. Every call site like `log.debug("...")` inside those modules stays byte-for-byte identical. Only what happens *after* that call — inside the logging subsystem — changes.
2. **P0 — Zero compromise on disk log completeness.** Every log line, at every level (including DEBUG), must still land in `server_debug.log`, in order, with nothing dropped, ever. "Batching" writes means grouping flushes for efficiency — it never means sampling, truncating, or discarding.
3. **P0 — Core sync engine gets priority over GUI whenever they contend for a resource.** In practice this means: worker threads must only ever do the *cheapest possible* logging operation (a non-blocking enqueue) and must never wait on disk I/O or the GUI.
4. **P1 — Ordering must be preserved.** Log lines must reach disk and the GUI in the same order they were generated. This means exactly one consumer thread drains `log_queue` — never two threads racing on the same queue.
5. **P1 — Disk write happens before GUI display, always**, inside the single dispatcher thread, sequentially. Rationale: the GUI must never display a line that isn't already safely on disk (crash-safety / consistency guarantee). See §4.3.
6. **P2 — Every change here must be independently testable** against a burst scenario, with before/after measurement of (a) GUI responsiveness, (b) files/hour, (c) sync success rate, before merging.

---

## 4. Target Architecture

```
sync_engine worker thread (watcher / journal / transfer / apply_ops / sync_ops)
        │
        │  logger.debug("...")   ← UNCHANGED call site, now just a fast enqueue
        ▼
   log_queue  (RAM, deque-backed queue.Queue — already exists, unchanged)
        │
        ▼
   ONE dedicated dispatcher/listener thread (new)
        │
        ├─ 1. pulls a batch off log_queue (drain-what's-there, or up to N)
        ├─ 2. writes batch to disk (server_debug.log), flush         ← FIRST
        └─ 3. forwards same batch to a separate GUI-facing queue      ← SECOND
        ▼
   GUI (Tk main thread) — gui_display_queue
        │
        └─ _poll_log(): drains up to N items per 150ms tick, one
           batched Text.insert() per tick, defers remainder to next tick
```

Key property: sync-engine worker threads only ever touch step "enqueue." They never wait on disk I/O and never wait on the GUI. The dispatcher thread absorbs all the slow work, off the sync engine's path entirely.

---

## 5. Implementation Items

### 5.1 Item 1 — Dispatcher thread + batched disk writes (`debug_logger.py`)

**Goal:** Remove the per-call synchronous disk flush from sync-engine worker threads. Replace the two direct handlers on `logger` with:
- A `QueueHandler` (fast, non-blocking — this is what worker threads hit).
- A single background listener thread that owns the real `FileHandler` and does the actual, batched disk writes.

**Guidance:**
- Use `logging.handlers.QueueHandler` / `logging.handlers.QueueListener` (standard library — do not hand-roll this).
- The listener thread should flush on a bounded policy, e.g. every N lines **or** every T milliseconds, whichever comes first — never "only when convenient." This keeps the "zero data loss" guarantee tight even under moderate load, not just bursts.
- **Flush-on-shutdown is mandatory.** Register the listener's `stop()` (which flushes remaining buffered records) against the app's exit path (`WM_DELETE_WINDOW` handler / process exit), so a normal close never drops the tail of a burst.
- **Crash safety note for future developers:** batching trades "flush every line" for "flush every N lines / T ms." This means in the event of a hard crash (power loss, kill -9), the last fraction-of-a-second of logs *not yet flushed* could theoretically be lost. This is standard and accepted practice (every production logging framework — Log4j AsyncAppender, Serilog, syslog — works this way), but it must be called out explicitly here so nobody "fixes" it later by reverting to per-line flush without understanding the throughput cost that reintroduces.
- Do not change `logger.setLevel(logging.DEBUG)` or any per-line log content/verbosity as part of this item. This item only changes the *delivery mechanism*, not what gets logged.

**Explicitly out of scope for this item:** touching `sync_engine/*` call sites, changing log levels, changing log message formatting.

---

### 5.2 Item 2 — Cap and batch `_poll_log()` (`gui.py`)

**Goal:** Stop the GUI's per-tick log drain from being unbounded.

**Guidance:**
- Pull at most N items (suggested starting point: 300) per 150ms tick from the GUI-facing queue.
- If more than N remain, process them on the *next* scheduled tick — never extend the current tick to "finish the job." Nothing is lost; it just catches up over a few ticks instead of stalling once.
- This item, by itself, does not change what is displayed — only how the display catches up during a backlog.

**Caution:** Do not reduce N so low that steady-state (non-burst) logging starts visibly lagging behind real time — N should be tuned against your actual steady 11,000 files/hr log volume, with burst headroom on top.

---

### 5.3 Item 3 — Batch the Text widget insert (`gui.py :: _append_log_entry` / `_poll_log`)

**Goal:** Reduce the number of expensive Tk/Tcl calls per tick.

**Guidance:**
- Within one `_poll_log()` tick, join the batch of lines into a single string and issue **one** `Text.insert()` call, instead of one `insert()` per line.
- The line-count check (`Text.index("end-1c")`) and the bulk trim (`Text.delete("1.0","800.0")`) should also run once per batch, not once per line.
- The Activity-feed keyword scan (`[Sync]`, `[Watcher]`, etc. → `_add_activity`) must still run per-line logically — loop over the batch in Python for that part, but keep the widget mutation itself batched to one call.
- Preserve existing behavior for the level filter (`ALL` / `INFO` / etc.) and autoscroll — these are per-line *decisions*, but the actual widget write for the lines that pass the filter should still be coalesced into one call per tick.

---

### 5.4 Item 4 — Cap in-memory `_log_entries` more aggressively (`gui.py`)

**Goal:** Keep `_refilter_log()` (triggered when the user changes the log-level filter dropdown) fast even after a long high-volume session.

**Guidance:**
- This is purely about the GUI's own RAM buffer used for re-rendering on filter change — it has no relationship to `server_debug.log` completeness.
- Tune the existing trim (`5000 → 4000`) based on observed session lengths; this is a UI responsiveness knob only.

---

## 6. Explicit Non-Goals (do not do these as part of this fix)

- Do **not** change any `sync_engine/*` file. If a fix here seems to require touching one, stop — that means the fix has drifted out of scope.
- Do **not** reduce log verbosity (e.g., dropping DEBUG-level calls) as a shortcut to "less GUI load." That would violate the zero-compromise-on-log-quality requirement. Verbosity reduction is not part of this plan and should not be substituted for it.
- Do **not** parallelize disk-write and GUI-forward across two separate consumer threads pulling from the same queue. This breaks ordering guarantees (§3, item 4) — the dispatcher does both steps itself, sequentially, in one thread.
- Do **not** reorder Item to "GUI first, disk second." This breaks the crash-consistency guarantee that nothing is shown on screen before it's durably logged (§4.3).

---

## 7. Validation Checklist (required before merge)

Run a controlled burst test (large test dataset dropped at once, sender side) before and after this change, and confirm all of the following:

- [ ] GUI remains responsive (clickable, redraws, tab switch) throughout the burst.
- [ ] `server_debug.log` contains every line that would have been present before the change — line-for-line, in order, nothing dropped, across a full burst-to-completion run.
- [ ] Files/hour throughput during the burst is **equal to or better than** baseline — never worse.
- [ ] Sync success rate / reconciliation results are unchanged (no new mismatches, no missed files, journal/inventory state identical to a baseline run of the same dataset).
- [ ] A forced app close (`WM_DELETE_WINDOW`) during an active burst still results in the full backlog reaching disk before shutdown completes.
- [ ] No `sync_engine/*` file shows a diff. If any does, treat it as a scope violation and revert.

---

## 8. Rollback Plan

Items 1–4 are additive/isolated to `debug_logger.py` and `gui.py`. If any validation check in §7 fails:
- Item 1 (dispatcher) can be reverted independently by restoring direct `FileHandler`/`_QueueHandler` attachment on `logger` — no dependency from Items 2–4 on Item 1's internals beyond "a queue exists and gets fed."
- Items 2–4 are independent of each other and of Item 1; each can be reverted alone without affecting the others.
- None of these items have any code path into `sync_engine/*`, so a revert here carries zero risk to sync correctness or state — worst case is a return to the pre-fix GUI behavior, not a new failure mode.

---

## 9. Notes for Future Developers

- The unbounded `log_queue` (`maxsize=0`) is intentional and should stay unbounded — it exists specifically so sync-engine threads are never made to wait on a full queue during a flood. Do not add a maxsize "for safety" without re-reading §2.3 and §3.
- If you ever see someone reduce DEBUG logging density in `sync_engine/*` to "solve" a GUI performance complaint, point them at this document — that is treating a symptom in the wrong module and violates the zero-compromise logging requirement.
- If Items 1–4 turn out to be insufficient on the largest bursts you test against, the next escalation (not covered by this document, deliberately deferred) is running the GUI as a fully separate OS process from the sync engine, communicating over IPC — the codebase already has a working precedent for this pattern in `cc_bridge.py` for the Command Centre tab. That is a larger, higher-risk change and should only be scoped after Items 1–4 are measured and found wanting.
- Whenever touching `debug_logger.py`, re-run the full validation checklist in §7 — the "no compromise" and "core engine priority" requirements apply to *any* future change to this file, not just this initial fix.
