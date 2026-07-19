"""
sync_engine.inventory
────────────────────────
Layer L2 — Inventory index (one of the "3-index" system).

RAM-first, disk-backed cache of every project's file/folder listing, plus
every path-resolution helper that turns a UUID (or a not-yet-saved metadata
dict) into a local filesystem Path. This is the most frequently read/written
index in the whole engine, which is exactly why the plan calls it out as the
highest-value split.

BUGFIX (found while adding logging): `_get_or_create_folder_uuid()` calls
`uuid.uuid4()` and `_now_ts()` but neither `uuid` nor `_now_ts` was imported
into this module — every call to this function would have raised a
`NameError` at runtime. Added the two missing imports below.

LOGGING NOTE: this is the highest-traffic index in the engine (every file
detection, move, copy, and delete touches it), so logging here focuses on
RAM-cache hits/misses, disk flush timing, and path-resolution walks, at
DEBUG level, plus INFO/WARNING for anything that changes durable state or
indicates corruption.
"""
import json
import threading
import uuid
from pathlib import Path

import debug_logger as log
from .config import SERVER_DIR
from .utils import _now_ts
from .firebase_client import _fb_set, _fb_delete
from .indexed_store import IndexedDict

INVENTORY_FILE_LOCK = threading.Lock()


def inventory_path(project: str) -> str:
    return f"ProjectSync/{project}/inventory"


def local_inventory_path(project: str) -> Path:
    return SERVER_DIR / project / ".inventory_cache.json"


_inventory_ram:   dict[str, dict] = {}
_inventory_dirty: dict[str, bool] = {}

# SURGERY — smart-shelf name index.
# _name_index[project][(item_type, parent_id, name)] = item_uuid
# This is still a derived/cache-shaped structure, but unlike the old design
# it is never updated by a second, separate call any writer could forget —
# it is kept correct as an intrinsic side effect of every write to
# inv["files"]/inv["folders"], because those are now IndexedDict instances
# (see indexed_store.py), not plain dicts. Every one of the project's
# existing writers (all of them — sender and receiver, already-correct and
# previously-broken alike) needs zero code changes to get this for free.
_name_index: dict[str, dict[tuple, str]] = {}
_inventory_locks: dict[str, threading.RLock] = {}

# FOLLOW-UP FIX: guards the lazy creation of a project's lock/shelves
# themselves. Without this, two threads hitting a brand-new project for
# the first time at the same instant could each pass the `is None` check
# before either had stored anything, mint two DIFFERENT RLock objects,
# and each go on believing theirs is "the" lock for that project — which
# would silently defeat every guarantee IndexedDict provides for that
# project until only one of the two lock objects was ever used again.
# This meta-lock only guards the rare "first touch of a project" path,
# never the hot per-record read/write path, so it costs nothing at
# steady state.
_locks_meta_lock = threading.RLock()


def _project_lock(project: str) -> threading.RLock:
    lock = _inventory_locks.get(project)
    if lock is None:
        with _locks_meta_lock:
            # re-check inside the meta-lock — another thread may have
            # already created it while we were waiting to acquire.
            lock = _inventory_locks.get(project)
            if lock is None:
                lock = threading.RLock()
                _inventory_locks[project] = lock
    return lock


def _make_indexed_type(project: str, item_type: str) -> IndexedDict:
    idx = _name_index.setdefault(project, {})
    lock = _project_lock(project)
    return IndexedDict(
        key_fn=lambda meta, _t=item_type: (_t, meta.get("parent_id"), meta.get("name")),
        index=idx,
        lock=lock,
    )


def find_uuid_by_name(project: str, item_type: str, parent_id: str, name: str):
    """O(1) lookup — always correct, never stale, because there is no
    separate index-update step anywhere in this codebase to skip."""
    get_local_inventory(project)  # ensures the project's shelves + index exist (cold-load path)
    return _name_index.get(project, {}).get((item_type, parent_id, name))


def _load_inventory_from_disk(project: str) -> dict:
    p = local_inventory_path(project)
    log.debug(f"[Inventory] _load_inventory_from_disk: checking {p} for '{project}'")
    with INVENTORY_FILE_LOCK:
        if p.exists():
            try:
                raw = p.read_text(encoding="utf-8")
                data = json.loads(raw)
                log.debug(f"[Inventory] Cold-load from disk: {project} "
                          f"({len(data.get('files',{}))} files, {len(data.get('folders',{}))} folders, "
                          f"{len(raw)} bytes on disk)")
                return data
            except Exception as e:
                log.warning(f"[Inventory] Cache corrupted on disk for '{project}': {e} — starting fresh")
        else:
            log.debug(f"[Inventory] No on-disk cache for '{project}' yet — starting fresh")
    return {"files": {}, "folders": {}}


def get_local_inventory(project: str) -> dict:
    if project not in _inventory_ram:
        # FOLLOW-UP FIX: the whole cold-load-and-build-shelves sequence now
        # happens under the same meta-lock that guards lock creation, with
        # a re-check on entry. Without this, two threads hitting a brand-
        # new project's first inventory access at the same instant could
        # each independently cold-load from disk and each build their own
        # separate shelf pair — the second one to finish would silently
        # overwrite the first in _inventory_ram, discarding any writes the
        # first thread's shelf had already accepted in between. This only
        # runs once per project (subsequent calls hit the RAM-HIT branch
        # below, no lock involved), so it costs nothing at steady state.
        with _locks_meta_lock:
            if project not in _inventory_ram:
                log.debug(f"[Inventory] get_local_inventory: RAM MISS for '{project}' — loading from disk")
                raw = _load_inventory_from_disk(project)

                # SURGERY: build the two smart shelves and populate them from
                # disk. Populating via __setitem__ (not a raw dict copy) means
                # the index is built correctly as a side effect of loading,
                # with the exact same code path used for every later write —
                # one mechanism, cold load included, nothing special-cased.
                files_shelf   = _make_indexed_type(project, "files")
                folders_shelf = _make_indexed_type(project, "folders")
                for uid, meta in raw.get("files", {}).items():
                    if isinstance(meta, dict):
                        files_shelf[uid] = meta
                for uid, meta in raw.get("folders", {}).items():
                    if isinstance(meta, dict):
                        folders_shelf[uid] = meta

                _inventory_ram[project] = {"files": files_shelf, "folders": folders_shelf}
                _inventory_dirty[project] = False
                log.debug(f"[Inventory] get_local_inventory: smart shelves built for '{project}' "
                          f"({len(files_shelf)} files, {len(folders_shelf)} folders, "
                          f"{len(_name_index.get(project, {}))} index entries)")
    else:
        log.debug(f"[Inventory] get_local_inventory: RAM HIT for '{project}' "
                  f"({len(_inventory_ram[project].get('files',{}))} files, "
                  f"{len(_inventory_ram[project].get('folders',{}))} folders)")
    return _inventory_ram[project]


def save_local_inventory(project: str, inventory: dict):
    file_count   = len(inventory.get("files", {}))
    folder_count = len(inventory.get("folders", {}))
    log.debug(f"[Inventory] save_local_inventory: '{project}' -> {file_count} files, "
              f"{folder_count} folders (RAM update + disk flush)")
    _inventory_ram[project] = inventory
    _inventory_dirty[project] = True
    p = local_inventory_path(project)
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(inventory, separators=(",", ":"))
        with INVENTORY_FILE_LOCK:
            p.write_text(payload, encoding="utf-8")
        _inventory_dirty[project] = False
        log.debug(f"[Inventory] save_local_inventory: flushed {len(payload)} bytes to {p}")
    except Exception as e:
        log.error(f"[Inventory] Disk flush failed for '{project}' (RAM is still current): {e}", exc_info=True)


def add_to_inventory(project: str, item_uuid: str, item_type: str, metadata: dict):
    log.debug(f"[Inventory] add_to_inventory: project='{project}' type={item_type} uuid={item_uuid} "
              f"name={metadata.get('name')!r} parent_id={metadata.get('parent_id')!r}")
    inv = get_local_inventory(project)
    # SURGERY: no explicit _name_index bookkeeping needed here anymore —
    # inv[item_type] is a smart shelf (IndexedDict); assigning into it below
    # keeps the name index correct as an intrinsic part of the write.
    inv[item_type][item_uuid] = metadata
    save_local_inventory(project, inv)
    _fb_set(f"{inventory_path(project)}/{item_type}/{item_uuid}", metadata)
    log.debug(f"[Inventory] Added {item_type} uuid={item_uuid} to {project} "
              f"(local RAM+disk updated, Firebase SET queued/sent)")


def remove_from_inventory(project: str, item_uuid: str, item_type: str):
    log.debug(f"[Inventory] remove_from_inventory: project='{project}' type={item_type} uuid={item_uuid}")
    inv = get_local_inventory(project)
    existed = item_uuid in inv.get(item_type, {})
    # SURGERY: .pop() on a smart shelf evicts the name-index entry as an
    # intrinsic part of the removal — no separate evict_*() call needed.
    inv[item_type].pop(item_uuid, None)
    save_local_inventory(project, inv)
    _fb_delete(f"{inventory_path(project)}/{item_type}/{item_uuid}")
    log.debug(f"[Inventory] Removed {item_type} uuid={item_uuid} from {project} "
              f"(existed_locally={existed}, local RAM+disk updated, Firebase DELETE sent)")


def get_inventory_item(project: str, item_uuid: str) -> dict | None:
    inv = get_local_inventory(project)
    item = inv.get("files", {}).get(item_uuid) or inv.get("folders", {}).get(item_uuid)
    log.debug(f"[Inventory] get_inventory_item({project}, {item_uuid}) -> "
              f"{'FOUND: ' + item.get('name', '?') if item else 'NOT FOUND'}")
    return item


def uuid_to_local_path(project: str, item_uuid: str) -> Path | None:
    log.debug(f"[Inventory] uuid_to_local_path: resolving '{project}'/{item_uuid} ...")
    inv = get_local_inventory(project)
    result = _uuid_to_local_path_from_inv(project, item_uuid, inv)
    log.debug(f"[Inventory] uuid_to_local_path({project}, {item_uuid}) -> {result}")
    return result


def _uuid_to_local_path_from_inv(project: str, item_uuid: str, inv: dict) -> Path | None:
    item = inv.get("files", {}).get(item_uuid) or inv.get("folders", {}).get(item_uuid)
    if not item:
        log.debug(f"[Inventory] _uuid_to_local_path_from_inv: uuid={item_uuid} not present in "
                  f"'{project}' inventory (files+folders)")
        return None
    parts   = [item.get("name", "")]
    parent_id = item.get("parent_id", "root")
    visited = set()
    hops = 0
    while parent_id and parent_id != "root":
        if parent_id in visited:
            log.warning(f"[Inventory] _uuid_to_local_path_from_inv: cycle detected in parent chain "
                        f"for uuid={item_uuid} at parent_id={parent_id} — stopping walk")
            break
        visited.add(parent_id)
        folder = inv.get("folders", {}).get(parent_id)
        if not folder:
            log.debug(f"[Inventory] _uuid_to_local_path_from_inv: parent folder {parent_id} not found "
                      f"in '{project}' inventory — path resolution truncated")
            break
        parts.append(folder.get("name", ""))
        parent_id = folder.get("parent_id", "root")
        hops += 1
    parts.reverse()
    resolved = SERVER_DIR / project / Path(*parts) if parts else None
    log.debug(f"[Inventory] _uuid_to_local_path_from_inv: uuid={item_uuid} resolved via {hops} parent hop(s) "
              f"-> {resolved}")
    return resolved


def find_children_uuids(project: str, folder_uuid: str) -> list:
    inv    = get_local_inventory(project)
    result = []
    # FIX 2: snapshot both dicts before iterating to avoid "dict changed size" error
    all_items = list({**inv.get("files", {}), **inv.get("folders", {})}.items())
    for uid, meta in all_items:
        if meta.get("parent_id") == folder_uuid:
            result.append(uid)
    log.debug(f"[Inventory] find_children_uuids({project}, {folder_uuid}): scanned {len(all_items)} item(s), "
              f"found {len(result)} direct child(ren)")
    return result


def uuid_to_local_path_from_meta(project: str, item_uuid: str, meta: dict) -> Path | None:
    log.debug(f"[Inventory] uuid_to_local_path_from_meta: resolving '{project}'/{item_uuid} "
              f"from provided (not-yet-saved) metadata name={meta.get('name')!r}")
    inv   = get_local_inventory(project)
    parts = [meta.get("name", item_uuid)]
    parent_id = meta.get("parent_id", "root")
    visited = set()
    while parent_id and parent_id != "root":
        if parent_id in visited:
            log.warning(f"[Inventory] uuid_to_local_path_from_meta: cycle detected for uuid={item_uuid} "
                        f"at parent_id={parent_id} — stopping walk")
            break
        visited.add(parent_id)
        folder = inv.get("folders", {}).get(parent_id)
        if not folder:
            break
        parts.append(folder.get("name", ""))
        parent_id = folder.get("parent_id", "root")
    parts.reverse()
    if not parts:
        log.debug(f"[Inventory] uuid_to_local_path_from_meta: no parts resolved for {item_uuid} -> None")
        return None
    resolved = SERVER_DIR / project / Path(*parts)
    log.debug(f"[Inventory] uuid_to_local_path_from_meta({project}, {item_uuid}) -> {resolved}")
    return resolved


def _get_or_create_folder_uuid(project: str, folder_name: str, parent_id: str) -> str:
    log.debug(f"[Inventory] _get_or_create_folder_uuid: looking for existing folder "
              f"name={folder_name!r} parent_id={parent_id!r} in '{project}'")
    inv = get_local_inventory(project)  # ensure loaded/shelves built

    # FOLLOW-UP FIX: this used to be find_uuid_by_name() (a lookup, lock
    # acquired and released) followed by add_to_inventory() (a separate
    # lock acquire/release) if nothing was found. The index itself was
    # never stale between those two calls, but two threads could still
    # both run the lookup, both see "nothing yet", and both create a
    # folder for the same name — a real duplicate, just no longer caused
    # by a stale index. get_or_create() holds the shelf's lock across
    # the whole check-and-create, so this is now one atomic step.
    def _factory():
        new_uuid = str(uuid.uuid4())
        meta = {
            "name":        folder_name,
            "parent_id":   parent_id,
            "created_at":  _now_ts(),
            "modified_at": _now_ts(),
        }
        return new_uuid, meta

    lookup_key = ("folders", parent_id, folder_name)
    folder_uuid, created = inv["folders"].get_or_create(lookup_key, _factory)

    if created:
        log.info(f"[Inventory] _get_or_create_folder_uuid: no existing folder found — created "
                 f"'{folder_name}' uuid={folder_uuid} under parent={parent_id} in '{project}' "
                 f"(atomic — no concurrent duplicate possible)")
        save_local_inventory(project, inv)
        _fb_set(f"{inventory_path(project)}/folders/{folder_uuid}", inv["folders"][folder_uuid])
    else:
        log.debug(f"[Inventory] _get_or_create_folder_uuid: found existing folder uuid={folder_uuid}")
    return folder_uuid


def _collect_recursive_uuids(project: str, parent_uuid: str) -> list:
    result   = [parent_uuid]
    children = find_children_uuids(project, parent_uuid)
    for child in children:
        result.extend(_collect_recursive_uuids(project, child))
    log.debug(f"[Inventory] _collect_recursive_uuids({project}, {parent_uuid}): "
              f"{len(result)} total uuid(s) collected ({len(children)} direct children)")
    return result
