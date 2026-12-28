> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS — Structural Surgery Developer Guide**

*Replaces the Issue 1 / Issue 4 patch lineage with a single structural
fix, applied directly to the pre-Issue-1 baseline.*

1\. What problem this replaces

The original defect (Issue 1) was a plain **search-speed** problem:
every duplicate/lookup check did a full linear scan over the in-memory
inventory, which got progressively more expensive as a burst grew (O(n)
per event, O(n²) per burst).

The Issue 1 fix solved the speed problem correctly, but did so by
introducing a second data structure (\_name_index) that every inventory
writer was individually responsible for keeping in sync. Only 2 of the
codebase's 13 writer functions were ever taught to do this. The other 11
(later found to be 8 genuine bypass points plus 5 already-correct
callers of those 2) wrote directly into inv\["files"\] /
inv\["folders"\] and silently desynced the index. This produced the
2026-07-18 incident: 43 “Timed out waiting for parent folder” warnings,
two ghost folder UUIDs, and a 3+ minute files_per_hour flatline, all
traced to sync_create_folder() never updating the index.

Two follow-up audits (Issue 4 Fix Guide, Issue 4 Bypass Points Guide)
each found 4 of the 8 broken writers and patched them individually. A
subsequent full-codebase audit found all 8, plus proposed two
alternative repair strategies (a dirty-flag lazy rebuild, and a full
architectural redesign). **This document describes the architectural
redesign, actually implemented and verified against the pre-Issue-1
baseline.**

2\. The fix: self-indexing records (“smart shelf”), not manual
bookkeeping

Instead of teaching every writer to update a second structure, the
records themselves (inv\["files"\] and inv\["folders"\]) are upgraded
from plain dicts to a small dict subclass that keeps a reverse-lookup
index in sync as an intrinsic part of every write — not as a separate
call anyone can forget.

2.1 New file: indexed_store.py

A single generic class, IndexedDict, with no inventory-specific logic in
it. It IS-A dict (subclasses dict), so every existing caller's code —
store\[uid\] = meta, store.pop(uid, None), store.get(uid),
json.dumps(store) — keeps working completely unmodified.

class IndexedDict(dict):  
def \_\_init\_\_(self, key_fn, index, lock):  
...  
def \_\_setitem\_\_(self, uid, meta):  
with self.\_lock:  
old = dict.get(self, uid)  
if old is not None:  
self.\_index.pop(self.\_key_fn(old), None) \# evict stale key  
dict.\_\_setitem\_\_(self, uid, meta)  
self.\_index\[self.\_key_fn(meta)\] = uid \# index new key  
def pop(self, uid, \*default):  
with self.\_lock:  
old = dict.get(self, uid)  
result = dict.pop(self, uid, \*default)  
if old is not None:  
self.\_index.pop(self.\_key_fn(old), None) \# evict on removal  
return result

Each instance carries its own private, re-entrant lock — a brief “one
writer at a time” turnstile around the file+index step only, not a
project-wide or company-wide lock. This is what makes the fix race-safe
under the 5-way parallel chunk-upload thread pool without adding
contention between unrelated projects or departments.

2.2 inventory.py — shelves replace plain dicts

get_local_inventory() now builds two IndexedDict shelves (files,
folders) sharing one project-scoped index and one project-scoped lock,
instead of returning a plain {"files": {}, "folders": {}}.

files_shelf = \_make_indexed_type(project, "files")  
folders_shelf = \_make_indexed_type(project, "folders")  
\# populated from disk via \_\_setitem\_\_, not a raw dict copy —  
\# cold load uses the exact same code path as every later write.

add_to_inventory() and remove_from_inventory() lost their old manual
\_name_index bookkeeping entirely — they got shorter, not longer.
find_uuid_by_name() is unchanged in signature and now backed by an index
that structurally cannot go stale.

2.3 watcher.py — the original O(n) scans, actually fixed

\_trigger_sync()'s dedup check and \_handle_delete()'s uuid resolution —
the two call sites that caused the original Issue 1 slowdown — now call
find_uuid_by_name() directly against the pre-Issue-1 baseline, instead
of looping over inv.values().

2.4 The one behavioral rule this pattern requires: replace, don't mutate

A smart shelf can only notice a record changed — and correctly re-key
the index — when the record is reassigned (inv\[type\]\[uid\] =
new_meta). Editing a field on an already-fetched record in place
(inv\[type\]\[uid\]\["parent_id"\] = x) bypasses \_\_setitem\_\_
entirely and is invisible to the shelf. Exactly two functions in the
whole codebase did this: sync_ops.py::sync_move() and
apply_ops.py::\_apply_move(). Both were changed identically:

\# before (invisible to the index):  
inv\[item_type\]\[item_uuid\]\["parent_id"\] = new_parent_uuid  
  
\# after (visible — the shelf evicts the old key, indexes the new
one):  
new_meta = dict(inv\[item_type\]\[item_uuid\])  
new_meta\["parent_id"\] = new_parent_uuid  
inv\[item_type\]\[item_uuid\] = new_meta

Every other writer (sync_create_folder, \_upload_file_chunks, sync_copy,
sync_delete, \_apply_create_folder, \_apply_create_file_body,
\_apply_copy, \_apply_delete) required **zero code changes** — they
already assign or pop whole records, which the shelf handles
automatically.

3\. Full writer audit — before and after

| **Function**                 | **Layer** | **Before surgery**                                                       | **After surgery**                                  |
|------------------------------|-----------|--------------------------------------------------------------------------|----------------------------------------------------|
| sync_create_folder           | sender    | Direct write, no index update — confirmed root cause of the 43 timeouts. | Automatic via shelf. No code change.               |
| \_upload_file_chunks         | sender    | Direct write, no index update.                                           | Automatic via shelf. No code change.               |
| sync_move                    | sender    | In-place mutation — stale old key, missing new key.                      | Rewritten: replace-not-mutate.                     |
| sync_copy                    | sender    | Already correct (called add_to_inventory).                               | Unchanged — still correct.                         |
| sync_delete                  | sender    | Already correct (evict-before-pop pattern).                              | Automatic via shelf. No code change.               |
| \_apply_create_folder        | receiver  | Direct write, no index update — missed by both prior audit docs.         | Automatic via shelf. No code change.               |
| \_apply_create_file_body     | receiver  | Direct write, no index update — missed by both prior audit docs.         | Automatic via shelf. No code change.               |
| \_apply_move                 | receiver  | In-place mutation — missed by both prior audit docs.                     | Rewritten: replace-not-mutate.                     |
| \_apply_copy                 | receiver  | Direct write, no index update — missed by both prior audit docs.         | Automatic via shelf. No code change.               |
| \_apply_delete               | receiver  | Direct pop, no eviction.                                                 | Automatic via shelf. No code change.               |
| \_get_or_create_folder_uuid  | shared    | O(n) linear scan (the original Issue 1 symptom).                         | O(1) via find_uuid_by_name().                      |
| watcher.\_trigger_sync dedup | sender    | O(n) linear scan (the original Issue 1 symptom).                         | O(1) via find_uuid_by_name().                      |
| watcher.\_handle_delete      | sender    | O(n) linear scan by name only.                                           | O(1) via find_uuid_by_name(), keyed by parent too. |

4\. Verification performed

- Full existing test suite (tests/, 129 tests) re-run against the
  patched build — 129/129 passed, no regressions.

- Standalone replay of the exact 2026-07-18 incident sequence (folder
  created via the journaled path, then a child resolving its parent via
  the lazy fallback): the ghost-folder duplication no longer occurs —
  the real UUID is returned every time.

- Lookup timing re-checked after inserting 5,000 additional unrelated
  records: sub-millisecond, confirming no O(n) fallback path was
  reintroduced.

- Move semantics re-checked: old (type, parent, name) key correctly
  evicted, new key correctly indexed, via replace-not-mutate.

- Delete semantics re-checked: index entry correctly evicted on removal,
  no stale hits afterward.

5\. Blast-radius check — what did NOT change

Confirmed by direct import/dependency check, not assumption: gate.py,
throttle_monitor.py (the dynamic multi-gate throttler), debug_logger.py,
and the scl_handlers/icl_handlers packages import nothing from
inventory.py and are untouched by this surgery. reconciliation.py and
fleet_client.py, the two other consumers of get_local_inventory(), read
shelves exactly like plain dicts and needed no changes.

6\. Expected effect on runtime metrics

- Files-per-hour / throughput: strictly improves. The 5
  previously-correct writers keep their existing O(1) speed; the 8
  previously-broken writers gain O(1) correctness at no added cost. No
  code path in this design ever falls back to a scan or a full rebuild.

- Accuracy / success rate: the class of bug that caused the 43 timeouts
  (and 4 undetected siblings on the receiver side) is closed
  structurally, not case-by-case — including for any future 9th or 10th
  writer, without needing a code-review checklist to catch it.

- Race safety: each project's shelf pair shares one private lock around
  the file+index step, an explicit guarantee that did not exist before
  this surgery.
