# MPSAS v25.7D — Inventory Structural Surgery: self-indexing shelves + atomic get-or-create

Companion docs: `MPSAS_Structural_Surgery_Developer_Guide_v2.docx`,
`Smart_Shelf_Pattern_Guide_v2.docx`.

Replaces the Issue 1 → Issue 4 patch lineage for `sync_engine/inventory.py`
with a single structural fix, verified against this baseline. Root cause
of the 2026-07-18 incident (43 "Timed out waiting for parent folder"
warnings, two ghost folder UUIDs, 3+ minute `files_per_hour` flatline).

## Revision 1 — self-indexing records ("smart shelf")

- **New file `sync_engine/indexed_store.py`** — generic `IndexedDict`, a
  dict subclass that keeps an external reverse-lookup index in sync as an
  intrinsic part of every write (`__setitem__`/`pop`), not a second step
  any writer can forget. Not inventory-specific — reusable by any future
  department (see `Smart_Shelf_Pattern_Guide_v2.docx`).
- **`sync_engine/inventory.py`** — `inv["files"]` / `inv["folders"]` are
  now `IndexedDict` shelves instead of plain dicts, built in
  `get_local_inventory()`. `_get_or_create_folder_uuid()` uses the O(1)
  index instead of the old O(n) linear scan.
- **`sync_engine/sync_ops.py`, `sync_engine/apply_ops.py`** — one
  behavioral rule required: never mutate a fetched record's field in
  place, always replace-and-reassign. Exactly two call sites needed this
  (`sync_move`, `_apply_move`); every other writer needed zero changes.
- **`sync_engine/watcher.py`** — `_trigger_sync()`'s dedup check and
  `_handle_delete()`'s uuid resolution now use the O(1) index instead of
  looping over `inv.values()` — this was the actual per-event bottleneck
  that let the watcher fall behind the OS event stream during a burst.

## Revision 2 — the race Revision 1 left open

Verification with real concurrent threads (not just sequential replay)
found `_get_or_create_folder_uuid()` still had a check-then-create race:
the index itself could never go stale, but two threads could both see
"not found" and both create a folder for the same key before either
finished. Given the engine's 5-way parallel chunk-upload thread pool,
this is a second, independent way to reproduce the same ghost-folder
symptom as the original incident.

- **`sync_engine/indexed_store.py`** — added `IndexedDict.get_or_create()`,
  which holds the shelf's lock across the check *and* the create so the
  two happen as one atomic step.
- **`sync_engine/inventory.py`** — `_get_or_create_folder_uuid()` rewritten
  onto `get_or_create()`. Also closes two smaller lazy-initialization
  races found while writing the concurrency test: `_project_lock()`
  (lock creation) and `get_local_inventory()`'s cold-load path (first
  touch of a brand-new project) now use double-checked locking under a
  shared `RLock`-based meta-lock, instead of an unguarded check-then-set.

## Verification

- Full existing suite (`tests/`, 129 tests): 129/129 passed, no
  regressions.
- `tests/test_surgery.py` — standalone replay of the exact 2026-07-18
  incident sequence: ghost-folder duplication no longer reproduces.
- `tests/test_concurrency_fix.py` (new) — 25 real OS threads released
  simultaneously via `threading.Barrier`, all racing to create the same
  not-yet-existing folder: exactly one UUID produced, exactly one record
  stored. Same test also races 25 threads on first touch of a brand-new
  project to confirm the cold-load race is closed.

## Blast radius

Touches only `sync_engine/indexed_store.py` (new + additive method),
`sync_engine/inventory.py`, `sync_engine/apply_ops.py`,
`sync_engine/sync_ops.py`, `sync_engine/watcher.py`. `gate.py`,
`throttle_monitor.py`, `debug_logger.py`, `scl_handlers/*`,
`icl_handlers/*`, `reconciliation.py`, and `fleet_client.py` import
nothing touched by this change and are unaffected.

## Explicitly out of scope

The on-disk JSON flush still goes through one global
`INVENTORY_FILE_LOCK` shared across all projects (pre-existing, unchanged
by this surgery) — disk writes for unrelated projects still serialize
behind each other. Not observed to be a problem in practice; a candidate
for a future, separate pass if disk-flush contention is ever measured.
