# MPSAS v25 — GUI Logging Pipeline Fix

Implements `MPSAS_Logging_Pipeline_Fix_Guide.md` in full. Scope: `debug_logger.py`
and `gui.py` only. **No file under `sync_engine/*` was modified** — verified
with a full-tree diff against v24 before release (zero diff).

## Problem (recap)

Sender-side GUI froze completely during large burst syncs. Root cause was two
compounding issues in the logging path, not the sync engine itself:

1. `gui.py::_poll_log()` drained the entire GUI log queue, unconditionally,
   every 150 ms — during a burst this meant thousands of Tk widget calls in one
   uninterrupted loop, monopolizing the Tk event loop.
2. Every `logger.debug()/.info()/...` call in `sync_engine/*` performed a
   **synchronous disk flush on the calling (sync-engine worker) thread** via
   `logging.FileHandler`, independent of the GUI entirely. This cost real
   files/hour throughput, not just GUI smoothness.

## What changed

### `debug_logger.py` — Item 1: dispatcher thread + batched disk writes
- Worker threads (sync engine and GUI alike) now only ever perform a
  non-blocking enqueue via the standard-library `logging.handlers.QueueHandler`.
- A single new dedicated background thread ("the dispatcher") owns the real
  file handler and:
  1. drains the ingestion queue,
  2. writes + flushes to disk in **batches** — every 200 records or every
     250 ms, whichever comes first (never "only when convenient"),
  3. forwards the *same* batch, in the *same* order, to the pre-existing
     GUI-facing `log_queue` — **disk always completes before GUI forwarding**.
- `stop_dispatcher()` flushes any remaining backlog and is wired into
  `gui.py`'s `_on_close()` (the `WM_DELETE_WINDOW` handler) — a normal app
  close never drops the tail of a burst. Also registered via `atexit` as a
  safety net.
- Zero change to: log levels, log line content/format, `LOG_FILE`/`LOG_DIR`
  locations, or the public API (`log.debug/info/warning/error/critical/section`,
  `log.LOG_FILE`, `log.LOG_DIR`, `log.log_queue`) — every other module's
  `import debug_logger as log` call sites are untouched.

### `gui.py` — Item 2: capped, batched `_poll_log()`
- Each 150 ms Tk tick now drains **at most 300** items from the GUI queue
  (tuned with headroom over steady ~11,000 files/hr volume). Any remainder is
  picked up on the *next* tick — nothing is lost, the UI just catches up over
  a few ticks instead of stalling for an entire backlog.

### `gui.py` — Item 3: batched Text widget insert
- `_append_log_entry()` → `_append_log_entries()` (batch-aware). Within one
  tick, all lines that pass the current level filter are joined into **one**
  `Text.insert()` call (using Tk's multi text/tag-pair insert form) instead of
  one `insert()` per line. The line-count check and bulk trim
  (`Text.delete("1.0","800.0")`) also now run once per batch. The
  Activity-feed keyword scan (`[Sync]`, `[Watcher]`, etc.) still runs per line
  logically — only the widget mutation itself is coalesced.
- `_append_log_entry()` (singular) is kept as a thin backward-compatible
  wrapper around the new batched method.

### `gui.py` — Item 4: RAM buffer trim
- Already matched the guide's suggested numbers in v24 (`5000 → 4000`); left
  as-is, now called out explicitly as a UI-only knob with no bearing on
  `server_debug.log` completeness.

## Validation performed before release

- Full-tree diff: **zero changes** under `sync_engine/*`.
- `py_compile` across every `.py` file in the project: clean.
- Synthetic burst test (6 worker threads × 2,000 lines each, interleaved):
  - Calling-thread enqueue cost: **~15 µs/line** (previously a blocking disk
    flush per line).
  - `server_debug.log`: **12,000 / 12,000** lines present, **zero loss**.
  - Per-thread line ordering: preserved end-to-end.
- Disk-before-GUI ordering test: GUI queue contents matched disk contents,
  same order, after a burst.
- Flush-on-shutdown test: burst of 500 lines immediately followed by
  `stop_dispatcher()` (simulating `WM_DELETE_WINDOW` firing mid-burst) —
  all 500 lines reached disk before shutdown completed.
- `_append_log_entries()` batching logic validated against a mock Text widget
  (tkinter isn't installable in the verification sandbox, so Tk-widget calls
  were exercised via a behavior-matching stub): level filtering honored,
  Activity-feed scan fires correctly, RAM trim triggers at >5000, and a
  300-line batch produces exactly **one** `insert()` call.

## Rollback

Per the design doc §8: Item 1 can be reverted independently (restore direct
`FileHandler` + queue-handler attachment in `debug_logger.py`). Items 2–4 are
independent of each other and of Item 1; each can be reverted alone. No item
has any code path into `sync_engine/*`, so a revert carries zero sync-engine
risk.
