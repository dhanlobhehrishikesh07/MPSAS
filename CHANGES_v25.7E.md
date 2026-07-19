# CHANGES_v25.7E — Concurrent-Write Race Surgery

## Issue addressed

Originally logged as: **"[Inventory] Disk flush failed ... dictionary changed
size during iteration"** — `json.dumps()` iterating a live `IndexedDict`
while another thread mutated it via `__setitem__`. Confirmed present in
`v25_7D_final`, and confirmed **still present and unpatched** in both
`issue_1_fixed_rec` and `issue_1_fixed_send` deliverables (neither touched
`save_local_inventory()`).

A full-codebase audit for the same fingerprint — any module-level shared
dict/list touched from more than one thread without a lock guarding **every**
touch (not just single-item writes) — found two more instances of the same
root cause, one already armed, one currently latent:

| # | File | Symbol | Status before this fix |
|---|---|---|---|
| 1 | `sync_engine/inventory.py` | `save_local_inventory()` | **Confirmed hit in production** (see `logs/server_debug.log`, 2026-07-19 15:40:47) |
| 2 | `sync_engine/watcher.py` | `_watchers` dict | Armed, unlocked — no incident logged yet, but reproducible in seconds under concurrent start/stop |
| 3 | `sync_engine/reconciliation.py` | `_RECONCILE_VERIFIED` / `_RECONCILE_LAST_RUN` | Latent — safe today only because Janitor happens to call it serially; would arm itself the moment Janitor is parallelized across projects |

## Fixes applied

**#2 and #3 — lock-everything.** Added one dedicated lock per module
(`watcher._watchers_lock`, `reconciliation._reconcile_state_lock`) and
wrapped every read, write, and iteration of the shared dict in it —
including snapshot-then-release for `stop_project_watchers()`, so the
lock is never held while calling into watcher-thread callbacks.

**#1 — single-writer flush architecture (deep surgery, not a patch).**
`save_local_inventory()` no longer serializes and writes to disk
synchronously on the caller's thread. It now:
1. Updates RAM immediately (unchanged — RAM stays instantly authoritative).
2. Drops the project name into a queue and returns immediately.

A single dedicated background thread (`InventoryFlusher`) is the only code
in the process allowed to serialize/write inventory files. It debounces
(`FLUSH_DEBOUNCE_SECONDS = 2.0`) so N rapid writes to one project collapse
into one flush, and it snapshots each shelf under that project's own lock
(`_project_lock`, already used by `IndexedDict`) before calling `json.dumps()`
— so the encoder only ever sees a frozen copy, never a live-mutating dict.
A failed flush re-queues itself instead of silently giving up. An
`atexit` hook flushes all dirty projects on normal process exit so a clean
shutdown never loses the last debounce window.

**No public API changed.** `get_local_inventory()`, `save_local_inventory()`,
`add_to_inventory()`, `remove_from_inventory()`, `start_project_watcher()`,
`stop_project_watchers()`, `run_reconciliation()` all keep their exact
existing signatures — verified against every call site in `apply_ops.py`,
`sync_ops.py`, `watcher.py`, `reconciliation.py`, `janitor.py`, `threads.py`,
`sync_engine/__init__.py`. Zero changes required in any dependent module.

New public helper: `flush_inventory_now(project=None)` — synchronous,
blocking flush, for shutdown paths and tests that need an on-disk guarantee
before proceeding.

## Virtual test results (see `vtest_race_suite.py`)

Run against this fixed codebase — 6/6 pass:
```
[PASS] inventory: no RuntimeError during concurrent writes
[PASS] inventory: RAM count matches expected
[PASS] inventory: on-disk snapshot matches RAM after flush
[PASS] watcher: no dict-mutation error during concurrent start/stop
[PASS] reconciliation: no dict-mutation error during concurrent cache access
[PASS] inventory: batched model faster than per-write full-rewrite model (~50x on synthetic 3000-write benchmark)
```

Negative control — the same suite run against the unpatched `v25_7D_final`
code fails exactly where expected:
```
[FAIL] watcher: RuntimeError('dictionary changed size during iteration')
[FAIL] reconciliation: RuntimeError('dictionary changed size during iteration')
```
(inventory's own test did not reproduce the crash in every control run —
narrower timing window — but the crash is independently confirmed from the
actual production log, and the fix removes the unlocked read structurally
regardless of reproduction odds in a short synthetic run.)

## Note

This has only been validated in a simulated/synthetic harness
(`vtest_race_suite.py`), isolated from real Firebase/Drive/filesystem-watch
dependencies via stubs. Real-world validation against actual burst/race
Server fixtures is the next step, not yet performed.
