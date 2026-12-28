> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS Issue 4 Fix — Developer Guide**

*\_name_index Bypass Points in sync_ops.py / apply_ops.py*

Companion to: MPSAS Issue 1 Fix — Developer Guide (O(1) Name-Index for
Watcher Dedup / Folder Lookup). Scope: this document covers five
specific call sites where the Issue 1 fix's derived \_name_index cache
is left stale because the code writes directly to
inv\["files"\]/inv\["folders"\] instead of routing through
add_to_inventory()/remove_from_inventory(). This is the exact
bypass-point risk Issue 1's own Section 5 checklist warned about, and it
is confirmed — via direct log tracing of a real burst run — to be the
root cause of the parent-folder timeouts and throughput collapse
observed on 2026-07-18.

1\. Problem Statement

After the Issue 1 fix shipped, a small-file burst test that creates new
folders and immediately populates them (small_file_burst/shard_000,
shard_001, ...) produced 43 "Timed out waiting for parent folder"
warnings on the receiver, each after the full 60-second
RETRY_WAIT_SECONDS wait, clustered on exactly two folder UUIDs. During
the same window, files_per_hour dropped to 0.0 for over three minutes,
dragging the run's average throughput down to roughly 480 files/hour
despite the burst itself peaking at 57,480 files/hour — actually higher
than the pre-fix baseline.

Root cause, confirmed by direct log tracing: the sender's watcher
creates a brand-new folder through the explicit, properly-journaled path
(sync_create_folder()), which correctly writes an inventory entry and a
CREATE_FOLDER journal event — but never updates \_name_index.
Milliseconds later, the first child file's parent-uuid resolution runs
the O(1) lookup (find_uuid_by_name(), via the lazy
\_get_or_create_folder_uuid() fallback from Issue 1's own guide), gets a
false miss against the stale index, and manufactures a second,
untracked, journal-less folder UUID for the same (parent_id, name). All
subsequent children in that folder resolve to this second, ghost UUID.
The receiver only ever learns about the first (real, journaled) UUID, so
it can never satisfy the folder-ready event the ghost UUID's children
are waiting on — every one of them times out and "proceeds anyway" with
a best-effort, potentially wrong, path resolution.

This is fully deterministic, not a timing race: sync_create_folder() has
no \_name_index-updating code at all, in any branch. It will reproduce
on every burst that creates a new folder and populates it in the same
pass. It did not appear before Issue 1 because the pre-fix code's
dedup/lookup read the authoritative inv\["folders"\] dict directly (a
full scan) rather than the derived cache — so the missing cache update
was invisible until something started relying on the cache.

Auditing the rest of sync_ops.py and apply_ops.py for the same bypass
pattern (direct inv\[...\]\[...\] = ... writes instead of routing
through add_to_inventory()/remove_from_inventory()) turned up four more
instances of the class, two of them independently confirmed as real bugs
and two confirmed correct by contrast. This guide covers all five
findings.

2\. Design Principle

- Every inventory mutation must update \_name_index at the same time it
  updates inv\["files"\]/inv\["folders"\] — not eventually, not after a
  network call, not "whenever something else happens to touch the same
  key."

- The only way to guarantee this is to route every inventory write
  through exactly two functions — add_to_inventory() and
  remove_from_inventory() — as Issue 1's own Section 2 states. Any
  function that reimplements the inventory write inline
  (inv\[type\]\[uuid\] = meta, or a direct .pop()) is a candidate for
  exactly this bug, whether or not it happens to be exercised yet.

- A function that mutates parent_id in place (a move) must be treated as
  an evict-old-key + set-new-key operation, since the index key includes
  parent_id — an in-place mutation invalidates the key without updating
  it.

- Preferred structural fix: refactor the three broken call sites to call
  add_to_inventory()/remove_from_inventory() for their local-bookkeeping
  step, the same way sync_copy() and sync_delete() (in sync_ops.py)
  already correctly do — rather than patching each call site's inline
  write with a copy of the three \_name_index lines. One shared code
  path is the only way to stop a sixth instance appearing later.

3\. Findings — Confirmed Bypass Points

3.1 sync_create_folder() — sync_ops.py (confirmed root cause)

Current code writes directly to inv\["folders"\] and never touches
\_name_index in any branch:

> def sync_create_folder(project, folder_name, parent_uuid="root") -\>
> str:
>
> ...
>
> \_fb_ref("/").update(atomic_package) \# journal + inventory, atomic
>
> inv = get_local_inventory(project)
>
> inv.setdefault("folders", {})\[folder_uuid\] = meta
>
> save_local_inventory(project, inv)
>
> return folder_uuid
>
> \# no \_name_index update anywhere in this function

Fix — add the index write immediately after the inventory write (minimal
patch):

> inv = get_local_inventory(project)
>
> inv.setdefault("folders", {})\[folder_uuid\] = meta
>
> save_local_inventory(project, inv)
>
> \# ISSUE 4 FIX — keep \_name_index in sync at this chokepoint too
>
> key = ("folders", parent_uuid, folder_name)
>
> \_name_index.setdefault(project, {})\[key\] = folder_uuid
>
> return folder_uuid

Preferred fix — route through add_to_inventory() instead of duplicating
the inventory write, so this function cannot drift from the index again:

> \_fb_ref("/").update(atomic_package) \# journal write only now
>
> add_to_inventory(project, folder_uuid, "folders", meta) \# inventory +
> index + local disk
>
> return folder_uuid

Note: add_to_inventory() also calls \_fb_set() for the inventory node,
which is redundant with the atomic_package write above; this is
acceptable (idempotent overwrite of the same path) but worth flagging
for a future cleanup pass rather than blocking this fix.

3.2 \_upload_file_chunks() — sync_ops.py, line ~240 (confirmed, same
class)

The parallel/chunked upload's completion step — the path every burst
file in this test actually completes through:

> inv = get_local_inventory(project)
>
> inv.setdefault("files", {})\[file_uuid\] = file_meta
>
> save_local_inventory(project, inv)
>
> \# no \_name_index update

Not yet visibly triggered in the traced logs — nothing currently does a
parent-lookup keyed on a file the way the folder case does — but any
dedup check against one of these files (watcher.\_trigger_sync()'s
"already tracked" check) will false-negative and re-dispatch it. Fix:
same pattern as 3.1 — either add the three \_name_index lines after the
inv write, or route the local-bookkeeping half through
add_to_inventory().

3.3 sync_move() — sync_ops.py, line ~352 (confirmed, correctness bug)

Mutates parent_id in place with no index update on either side of the
change:

> \_fb_ref("/").update(atomic_package)
>
> inv\[item_type\]\[item_uuid\]\["parent_id"\] = new_parent_uuid
>
> save_local_inventory(project, inv)
>
> \# old (item_type, old_parent, name) key is now stale
>
> \# new (item_type, new_parent_uuid, name) key was never created

Because the index key includes parent_id, this is not burst-dependent —
a single move breaks find_uuid_by_name() for that item at its new
location, while the old location keeps resolving to it incorrectly. Fix:

> name = inv\[item_type\]\[item_uuid\].get("name")
>
> old_key = (item_type, old_parent, name)
>
> new_key = (item_type, new_parent_uuid, name)
>
> inv\[item_type\]\[item_uuid\]\["parent_id"\] = new_parent_uuid
>
> save_local_inventory(project, inv)
>
> \# ISSUE 4 FIX — evict old key, set new key
>
> \_name_index.get(project, {}).pop(old_key, None)
>
> \_name_index.setdefault(project, {})\[new_key\] = item_uuid

3.4 apply_ops.py::\_apply_delete() (confirmed, distinct from
sync_ops.py::sync_delete())

This is the receiver-side replay of a delete op — not to be confused
with sync_ops.py's sync_delete() (sender-initiated), which is already
correct. Both branches here pop directly with no eviction:

> if is_recursive:
>
> all_uuids = \_collect_recursive_uuids(project, item_uuid)
>
> inv = get_local_inventory(project)
>
> for uid in all_uuids:
>
> for t in ("files", "folders"):
>
> inv.get(t, {}).pop(uid, None) \# no evict_name_index_entry()
>
> save_local_inventory(project, inv)
>
> else:
>
> inv = get_local_inventory(project)
>
> for t in ("files", "folders"):
>
> inv.get(t, {}).pop(item_uuid, None) \# no evict_name_index_entry()
>
> save_local_inventory(project, inv)

Fix — mirror the pattern already used correctly elsewhere in this same
file (line ~287-296) and in sync_ops.py::sync_delete():

> if is_recursive:
>
> all_uuids = \_collect_recursive_uuids(project, item_uuid)
>
> inv = get_local_inventory(project)
>
> for uid in all_uuids:
>
> for t in ("files", "folders"):
>
> evict_name_index_entry(project, t, inv.get(t, {}).get(uid))
>
> inv.get(t, {}).pop(uid, None)
>
> save_local_inventory(project, inv)
>
> else:
>
> inv = get_local_inventory(project)
>
> for t in ("files", "folders"):
>
> evict_name_index_entry(project, t, inv.get(t, {}).get(item_uuid))
>
> inv.get(t, {}).pop(item_uuid, None)
>
> save_local_inventory(project, inv)

3.5 save_local_inventory() — O(n) full-file rewrite per event (open,
lower priority)

Every add_to_inventory()/remove_from_inventory() call ends with
json.dumps(inventory) over the whole project inventory, then a full
synchronous disk write inside INVENTORY_FILE_LOCK. Benchmarked directly:
with this call live, per-event cost grows from ~0.47ms to ~3.15ms across
a 6,000-event run (roughly linear growth, i.e. O(n) marginal cost,
O(n^2) over a burst); with it stubbed out, per-event cost stays flat at
~0.1ms regardless of inventory size. This is the same asymptotic shape
as the original Issue 1 defect, just moved from the read side (scan) to
the write side (disk flush), and Issue 1 never addressed it. Not
implicated in the specific failure traced in Section 1 — this is a
throughput ceiling, not a correctness bug — so it is lower priority than
3.1-3.4, but should not be considered closed by Issue 1 or Issue 4.

Suggested direction for a future pass (not specified in detail here):
debounce/batch the local disk flush the way debug_logger.py's dispatcher
already batches log writes — flush every N events or every T seconds
rather than on every single mutation — while keeping the Firebase write
and the in-memory update synchronous and per-event as they are today.

4\. Correct-by-contrast — What NOT to change

Two functions in sync_ops.py already do this correctly and should be
used as the reference pattern, not modified:

- sync_copy() — calls add_to_inventory(project, new_uuid, item_type,
  new_meta) for its new item; index stays in sync.

- sync_delete() (sender-initiated) — calls evict_name_index_entry()
  before popping, in both the recursive and single-item branches.

gate.py, throttle_monitor.py, janitor.py, and reconciliation.py remain
untouched by this guide, per the same scoping Issue 1 used.

5\. Testing / Verification Plan

- Unit: create a folder via sync_create_folder(), then immediately call
  find_uuid_by_name() for the same (parent_id, name) — must return the
  same uuid, not None, with no delay.

- Unit: complete a chunked upload via \_upload_file_chunks(), then call
  find_uuid_by_name() for the file's (parent_id, name) — must resolve
  immediately.

- Unit: call sync_move() on an item, then confirm find_uuid_by_name()
  misses at the old (parent_id, name) and hits at the new one.

- Unit: replay a recursive apply_ops.py delete, then confirm
  find_uuid_by_name() returns None for every deleted (type, parent_id,
  name) — not a stale uuid.

- Regression: re-run the exact small_file_burst scenario that produced
  the 43 timeouts on 2026-07-18 (new folders created and populated in
  the same pass) — confirm zero "Timed out waiting for parent folder"
  warnings and no ghost folder UUIDs appear in the sender log.

- Regression: confirm files_per_hour no longer flatlines to 0.0 for
  extended periods during a create-heavy burst that includes new
  folders.

- Confirm no behavior change for gate, throttle_monitor, janitor, or
  reconciliation modules.

6\. Explicitly Out of Scope

This guide intentionally does not address:

- save_local_inventory()'s O(n) disk-flush cost beyond flagging it in
  Section 3.5 — a proper fix (debounced/batched flush) is separate
  follow-on work.

- Any redesign of the lazy vs. explicit folder-creation split in
  watcher.py/\_get_or_create_folder_uuid() — the fix here closes the
  index gap that made the split unsafe, without needing to merge or
  block the two paths against each other.

- Inotify event-queue overflow and ingestion-worker partitioning (Issues
  2 and 3 from the original Issue 1 guide) — unaffected by this document
  and tracked separately.
