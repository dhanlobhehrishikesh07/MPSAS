> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS Issue 4 — Developer Guide**

*\_name_index Bypass Points Introduced by the Issue-1 Fix*

**Companion to:** MPSAS Issue 1 O(1) Name-Index Developer Guide, and the
forensic trace of the issue_1_fix_send / issue_1_fix_rec burst-test run
(2026-07-18, 15:46–16:05) showing 43 parent-folder timeouts against two
ghost folder UUIDs.

1\. Problem Statement

The Issue 1 fix (O(1) \_name_index cache) was applied to the two
designated inventory-write chokepoints, add_to_inventory() and
remove_from_inventory(), exactly as its own Section 2 design principle
required. What the fix's own Section 5 checklist did not fully audit is
that several other functions in sync_ops.py and apply_ops.py write
directly to inv\["files"\]/inv\["folders"\] without going through either
chokepoint, and without updating \_name_index inline as an alternative.
These are bypass points the checklist was designed to catch, and did
catch some of — but not all.

The visible symptom: during the 2026-07-18 fixed-build burst test, two
new folders (shard_000, shard_001) were each created twice — once
correctly via the explicit sync_create_folder() path (journaled, uuid
9292ad42…), and once as an untracked duplicate via the lazy
\_get_or_create_folder_uuid() fallback (not journaled, uuid 504faf00…),
because \_name_index never learned about the first one. Every child file
placed under the real folder resolved against the untracked duplicate on
the receiver side, timing out after the full 60s wait, 43 times across
the run, and flatlining files_per_hour for over 3 minutes.

2\. Root Cause

Confirmed by direct code read, not inference from logs:
sync_create_folder() in sync_ops.py writes to the inventory directly and
never touches \_name_index — not late, not intermittently, absent:

def sync_create_folder(project, folder_name, parent_uuid="root"):  
...  
\_fb_ref("/").update(atomic_package) \# journal + inventory write  
inv = get_local_inventory(project)  
inv.setdefault("folders", {})\[folder_uuid\] = meta  
save_local_inventory(project, inv)  
return folder_uuid  
\# no \_name_index line exists anywhere in this function

**This is deterministic, not a timing race.** Every folder created
through this path is permanently invisible to find_uuid_by_name() until
some other code path — such as the lazy fallback, which does call
add_to_inventory() — independently manufactures a second entry for the
same name/parent. That second entry is the untracked duplicate. No burst
timing, Firebase latency, or thread scheduling is required to trigger
it: it happens on every single explicit folder creation, every time.

An earlier hypothesis in this investigation proposed that
add_to_inventory() updates \_name_index too late — after its \_fb_set()
network call rather than immediately after the in-memory write —
creating a ~300ms race window. That ordering issue is real and worth
fixing on its own merits, but it is **not** what produced the
shard_000/shard_001 duplicates: the log tag \[Sync:CREATE_FOLDER\] at
those timestamps traces to sync_create_folder(), not add_to_inventory()
— the \[Inventory\] add_to_inventory tag only appears once in that
sequence, attached to the second, duplicate UUID. sync_create_folder()
has no such line to reorder.

3\. Audit — Every Direct inv\[...\]\[...\] Write in sync_ops.py

|                        |                                          |                                              |                                                |
|------------------------|------------------------------------------|----------------------------------------------|------------------------------------------------|
| **Function**           | **Direct inv write?**                    | **\_name_index handling**                    | **Status**                                     |
| sync_create_folder()   | inv\["folders"\]\[uuid\] = meta          | none                                         | BROKEN — confirmed root cause                  |
| \_upload_file_chunks() | inv\["files"\]\[uuid\] = file_meta       | none                                         | BROKEN — same class, not yet visibly triggered |
| sync_move()            | inv\[type\]\[uuid\]\["parent_id"\] = ... | none (key includes parent_id)                | BROKEN — correctness bug, not burst-dependent  |
| sync_copy()            | —                                        | calls add_to_inventory()                     | Correct                                        |
| sync_delete()          | —                                        | calls evict_name_index_entry() both branches | Correct                                        |

3.1 sync_create_folder() — line ~276

3.2 \_upload_file_chunks() — line ~240

This is the completion path for parallel/chunked uploads — the path
every one of the 2,875 burst files actually completes through, not an
edge case:

\_fb_ref("/").update(atomic_bundle)  
  
inv = get_local_inventory(project)  
inv.setdefault("files", {})\[file_uuid\] = file_meta  
save_local_inventory(project, inv)  
log.info(f"\[Upload\] ATOMIC SUCCESS: {local_path.name} (Parallel)")  
\# no \_name_index line anywhere in this function

No timeout has been observed from this gap yet, because nothing in the
traced burst did a find_uuid_by_name() lookup keyed on one of these
files before the fix. But the exposure is identical in kind to Section
2: any later dedup check (\_trigger_sync()'s "already tracked" test)
against one of these files will false-negative and re-upload it, since
\_name_index never learned it exists.

3.3 sync_move() — line ~352

old_parent = inv\[item_type\]\[item_uuid\].get("parent_id", "root")  
...  
\_fb_ref("/").update(atomic_package)  
inv\[item_type\]\[item_uuid\]\["parent_id"\] = new_parent_uuid  
save_local_inventory(project, inv)

Since \_name_index keys on (item_type, parent_id, name), changing
parent_id in place invalidates the key without updating it: the *old*
key still resolves to this item at a location it no longer occupies, and
the *new* key is never created, so the item becomes unfindable at its
real location. Unlike Sections 3.1–3.2, this does not require a burst —
a single move triggers it.

4\. Receiver-Side Gap — apply_ops.py::\_apply_delete()

Independent of the three above: the receiver-side delete-replay function
bypasses evict_name_index_entry() in both branches. Contrast with
sync_ops.py::sync_delete(), the sender-side equivalent, which is correct
— this is specifically the receiver replay path that was missed:

def \_apply_delete(project, item_uuid, meta):  
...  
if is_recursive:  
all_uuids = \_collect_recursive_uuids(project, item_uuid)  
inv = get_local_inventory(project)  
for uid in all_uuids:  
for t in ("files", "folders"):  
inv.get(t, {}).pop(uid, None) \# no evict_name_index_entry()  
save_local_inventory(project, inv)  
else:  
inv = get_local_inventory(project)  
for t in ("files", "folders"):  
inv.get(t, {}).pop(item_uuid, None) \# no evict_name_index_entry()  
save_local_inventory(project, inv)

5\. The Fix

**Structural fix, preferred over patching each site individually:**
route all five call sites through the two existing chokepoints —
add_to_inventory() and evict_name_index_entry()/remove_from_inventory()
— the same way sync_copy() and sync_delete() already do. This makes it
structurally impossible for a sixth call site to repeat the same
mistake, versus patching each function's inline index bookkeeping
separately.

5.1 sync_create_folder()

\_fb_ref("/").update(atomic_package)  
add_to_inventory(project, folder_uuid, "folders", meta) \# replaces the
two inline  
\# inv\[...\]=... / save_local_inventory() lines  
return folder_uuid

5.2 \_upload_file_chunks()

\_fb_ref("/").update(atomic_bundle)  
add_to_inventory(project, file_uuid, "files", file_meta) \# replaces the
inline  
\# inv\[...\]=... / save_local_inventory() lines  
log.info(f"\[Upload\] ATOMIC SUCCESS: {local_path.name} (Parallel)")

5.3 sync_move()

old_meta = dict(inv\[item_type\]\[item_uuid\]) \# snapshot before
mutating, for eviction  
\_fb_ref("/").update(atomic_package)  
evict_name_index_entry(project, item_type, old_meta)  
inv\[item_type\]\[item_uuid\]\["parent_id"\] = new_parent_uuid  
save_local_inventory(project, inv)  
new_meta = inv\[item_type\]\[item_uuid\]  
key = (item_type, new_parent_uuid, new_meta.get("name"))  
\_name_index.setdefault(project, {})\[key\] = item_uuid

5.4 apply_ops.py::\_apply_delete()

if is_recursive:  
all_uuids = \_collect_recursive_uuids(project, item_uuid)  
inv = get_local_inventory(project)  
for uid in all_uuids:  
for t in ("files", "folders"):  
evict_name_index_entry(project, t, inv.get(t, {}).get(uid))  
inv.get(t, {}).pop(uid, None)  
save_local_inventory(project, inv)  
else:  
inv = get_local_inventory(project)  
for t in ("files", "folders"):  
evict_name_index_entry(project, t, inv.get(t, {}).get(item_uuid))  
inv.get(t, {}).pop(item_uuid, None)  
save_local_inventory(project, inv)

6\. Explicitly Out of Scope / Lower Priority

- save_local_inventory()'s full-file JSON rewrite on every event (O(n)
  disk-flush cost) — real, previously identified, not implicated in the
  43 timeouts traced in this guide. Tracked separately.

- The add_to_inventory() \_fb_set()-then-\_name_index ordering (~300ms
  theoretical race window) — real in principle, but not the mechanism
  behind the incident this guide documents. Worth closing (move the
  \_name_index update immediately after the in-memory write, before the
  network call) but not urgent relative to Sections 3–4.

- Issue 2 (silent inotify event-queue overflow) and Issue 3
  (partitioned/autoscaled ingestion) — unrelated, tracked separately per
  the Issue 1 guide.

7\. Testing / Verification Plan

- Unit: create a brand-new folder via sync_create_folder(), immediately
  call find_uuid_by_name() for it — must return the correct uuid, not
  None.

- Unit: complete a parallel/chunked upload via \_upload_file_chunks(),
  immediately call find_uuid_by_name() for the file — must return the
  correct uuid.

- Unit: move an item via sync_move(), confirm find_uuid_by_name() under
  the old (type, old_parent, name) key returns None, and under the new
  key returns the correct uuid.

- Unit: receiver-side recursive delete via \_apply_delete(), confirm no
  stale entries remain in \_name_index for any pruned uuid.

- Regression: re-run the exact burst scenario that surfaced this — new
  folder(s) created and immediately populated with files in the same
  burst — and confirm zero "Timed out waiting for parent folder" lines
  and zero duplicate folder UUIDs for the same (parent, name).

- Regression: repeat with a move-then-populate sequence and a
  delete-then-recreate sequence, since neither was exercised by the
  original burst test.
