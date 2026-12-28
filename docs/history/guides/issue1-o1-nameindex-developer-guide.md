> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS Issue 1 Fix — Developer Guide**

*O(1) Name-Index for Watcher Dedup / Folder Lookup*

Companion to: MPSAS_v25.7C burst-test forensic findings (small-file
burst, 2,875 files). Scope: this document covers Issue 1 ONLY — the O(n)
inventory scan. Issue 2 (silent inotify event-queue overflow / no
ground-truth rescan) and Issue 3 (partitioned/autoscaled ingestion
workers) are explicitly OUT OF SCOPE here and are tracked separately.

1\. Problem Statement

During the small-file burst test (2,875 files copy-pasted into the
watched project directory in a single burst), the sender only dispatched
~1,540 of 2,875 files. Forensic analysis of the sender's debug log
showed the miss rate growing as the burst progressed (multiple
contiguous gaps, worse later in the run than earlier), rather than being
uniform from the start.

Root cause: the per-event duplicate check in the file watcher does a
full linear scan over the in-memory inventory before logging (and
therefore before uploading) every new file. As the inventory grows
during a burst, this scan gets progressively more expensive — an O(n)
cost per event, and O(n²) total across a burst of n files. Under
sustained high event rates this causes the watcher's single dispatch
thread to fall behind the OS-level filesystem event stream, contributing
directly to event loss.

This document specifies the fix for that scan cost only: replacing the
O(n) linear scan with an O(1) hash-map lookup. It does not change
gate.py, throttle_monitor.py, janitor.py, or reconciliation.py — none of
those are touched or need to be.

2\. Design Principle

- The duplicate/lookup check being fixed is always the same question, in
  three different call sites: “does an item with this name already exist
  under this parent?”

- A dict keyed on (item_type, parent_id, name) → uuid answers that
  question in O(1), regardless of how large the inventory has grown.

- This index is a pure cache, derived entirely from the existing
  files/folders dicts. It carries no new information and must never be
  treated as a second source of truth — the existing inventory dicts
  remain authoritative.

- All writes to the inventory already funnel through exactly two
  functions — add_to_inventory() and remove_from_inventory() — so the
  index can be kept consistent by updating it in those two places only,
  plus one cold-load rebuild.

- Any code path that bypasses those two functions and mutates
  inv\["files"\]/inv\["folders"\] directly must either be routed through
  them, or must also update the index inline — see Section 5.

3\. The Fix

3.1 New data structure

Add one new in-memory structure alongside the existing \_inventory_ram
cache in inventory.py:

> \# inventory.py
>
> \# name_index\[project\]\[(item_type, parent_id, name)\] = item_uuid
>
> \# Pure derived cache -- rebuilt from files/folders on cold load,
>
> \# kept in sync by add_to_inventory() / remove_from_inventory() only.
>
> \_name_index: dict\[str, dict\[tuple, str\]\] = {}

3.2 Build/rebuild the index (cold load only — O(n) once, not per event)

\_load_inventory_from_disk() already runs once per project, on RAM miss.
Extend it to populate the index at the same time:

> def \_build_name_index(inv: dict) -\> dict\[tuple, str\]:
>
> idx = {}
>
> for item_type in ("files", "folders"):
>
> for uid, meta in inv.get(item_type, {}).items():
>
> key = (item_type, meta.get("parent_id"), meta.get("name"))
>
> idx\[key\] = uid
>
> return idx
>
> def get_local_inventory(project: str) -\> dict:
>
> if project not in \_inventory_ram:
>
> \_inventory_ram\[project\] = \_load_inventory_from_disk(project)
>
> \_inventory_dirty\[project\] = False
>
> \_name_index\[project\] =
> \_build_name_index(\_inventory_ram\[project\]) \# NEW
>
> return \_inventory_ram\[project\]

3.3 Keep it in sync at the two mutation chokepoints

> def add_to_inventory(project: str, item_uuid: str, item_type: str,
> metadata: dict):
>
> inv = get_local_inventory(project)
>
> inv.setdefault("files", {})
>
> inv.setdefault("folders", {})
>
> inv\[item_type\]\[item_uuid\] = metadata
>
> save_local_inventory(project, inv)
>
> \_fb_set(f"{inventory_path(project)}/{item_type}/{item_uuid}",
> metadata)
>
> \# NEW — keep name_index consistent
>
> key = (item_type, metadata.get("parent_id"), metadata.get("name"))
>
> \_name_index.setdefault(project, {})\[key\] = item_uuid
>
> def remove_from_inventory(project: str, item_uuid: str, item_type:
> str):
>
> inv = get_local_inventory(project)
>
> meta = inv.get(item_type, {}).get(item_uuid) \# NEW — read before pop
>
> inv.setdefault(item_type, {}).pop(item_uuid, None)
>
> save_local_inventory(project, inv)
>
> \_fb_delete(f"{inventory_path(project)}/{item_type}/{item_uuid}")
>
> \# NEW — keep name_index consistent
>
> if meta is not None:
>
> key = (item_type, meta.get("parent_id"), meta.get("name"))
>
> \_name_index.get(project, {}).pop(key, None)

3.4 New lookup helper

> def find_uuid_by_name(project: str, item_type: str, parent_id: str,
> name: str):
>
> """O(1) replacement for the old linear name+parent_id scan."""
>
> get_local_inventory(project) \# ensures \_name_index\[project\] exists
> (cold-load path)
>
> return \_name_index.get(project, {}).get((item_type, parent_id, name))

4\. Call-Site Changes

4.1 watcher.py — \_trigger_sync() dedup check

Before:

> for item_type in ("files", "folders"):
>
> for meta in list(inv.get(item_type, {}).values()):
>
> if (meta.get("name") == path.name and
>
> meta.get("parent_id") == parent_uuid):
>
> log.debug(...)
>
> return

After:

> from .inventory import find_uuid_by_name \# add to imports
>
> for item_type in ("files", "folders"):
>
> if find_uuid_by_name(self.project, item_type, parent_uuid, path.name):
>
> log.debug(f"\[Watcher\] {path.name} already tracked under "
>
> f"parent={parent_uuid} — skipping to avoid re-upload loop")
>
> return

4.2 watcher.py — \_handle_delete()

This one keys on name only (no parent_id available at delete time in the
original code), so the index lookup needs a small helper that scans by
name across both types — but this still only touches the O(1) index, not
the full inventory:

> \# Before:
>
> for t in ("files", "folders"):
>
> for uid, meta in list(inv.get(t, {}).items()):
>
> if meta.get("name") == name:
>
> sync_delete(self.project, uid)
>
> return
>
> \# After — use the already-known parent_uuid the same way
> \_trigger_sync does
>
> \# (compute it via self.\_get_parent_uuid(path) exactly as
> \_trigger_sync already
>
> \# does) so this becomes an exact-key lookup instead of a name-only
> scan:
>
> parent_uuid = self.\_get_parent_uuid(path)
>
> for item_type in ("files", "folders"):
>
> uid = find_uuid_by_name(self.project, item_type, parent_uuid, name)
>
> if uid:
>
> log.debug(f"\[Watcher\] Matched deleted path {name} -\> uuid={uid}, "
>
> f"dispatching sync_delete")
>
> sync_delete(self.project, uid)
>
> return
>
> log.debug(f"\[Watcher\] Deleted path {name} had no matching inventory
> entry — ignoring")

Note: computing parent_uuid here is the same call \_trigger_sync already
makes — no new capability is being added, this only removes the linear
scan.

4.3 inventory.py — \_get_or_create_folder_uuid()

Before:

> for uid, meta in list(inv.get("folders", {}).items()):
>
> if meta.get("name") == folder_name and meta.get("parent_id") ==
> parent_id:
>
> return uid

After:

> existing = find_uuid_by_name(project, "folders", parent_id,
> folder_name)
>
> if existing:
>
> log.debug(f"\[Inventory\] \_get_or_create_folder_uuid: found existing
> folder uuid={existing}")
>
> return existing

5\. Consistency Checklist — Bypass Points

The following locations mutate inv\["files"\]/inv\["folders"\] directly,
bypassing add_to_inventory()/remove_from_inventory(). Each one must
either be redirected through those functions, or given an equivalent
inline \_name_index update. Verify all of these before considering the
fix complete:

- sync_ops.py — direct .pop(uid, None) calls on inv\["files"\] /
  inv\["folders"\] during delete/move handling.

- apply_ops.py — direct inv.get("files", {}).pop(file_uuid, None) during
  replay/apply of a delete op.

- Any future code that writes to inv\[item_type\]\[uuid\] directly
  instead of calling add_to_inventory() will silently desync the index —
  treat add_to_inventory()/remove_from_inventory() as the only
  sanctioned write path going forward, and consider asserting on that in
  code review.

6\. Testing / Verification Plan

- Unit: construct an inventory with N synthetic entries (N = 10, 1000,
  5000), call find_uuid_by_name() and confirm O(1)-shaped timing (flat,
  not growing with N).

- Unit: add → lookup → remove → lookup-again for both files and folders;
  confirm the index reflects each state change immediately.

- Regression: re-run the exact small-file-burst test (2,875 files, same
  manifest) that originally surfaced the issue. Compare the sender log's
  OS_EVENT: Created count against the manifest — the per-event dedup
  cost should no longer grow over the course of the burst.

- Confirm no change in behavior for the janitor, throttle_monitor, gate,
  or reconciliation modules — none of them read \_name_index and none
  should be touched by this change.

7\. Explicitly Out of Scope

This guide intentionally does not address:

- Detecting or recovering from kernel-level inotify event-queue overflow
  (silent event loss when the burst rate outpaces the watcher even with
  an O(1) dedup check).

- Partitioned / autoscaled ingestion workers for very large bursts
  beyond a single thread's sustained throughput.

Both are tracked as separate follow-on work. This fix resolves the
specific defect that caused the burst test to degrade progressively
(quadratic scan cost); it raises the practical ceiling substantially but
does not remove all upper bounds on burst size.
