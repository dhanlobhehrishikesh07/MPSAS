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

INVENTORY_FILE_LOCK = threading.Lock()


def inventory_path(project: str) -> str:
    return f"ProjectSync/{project}/inventory"


def local_inventory_path(project: str) -> Path:
    return SERVER_DIR / project / ".inventory_cache.json"


_inventory_ram:   dict[str, dict] = {}
_inventory_dirty: dict[str, bool] = {}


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
        log.debug(f"[Inventory] get_local_inventory: RAM MISS for '{project}' — loading from disk")
        _inventory_ram[project] = _load_inventory_from_disk(project)
        _inventory_dirty[project] = False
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
    inv.setdefault("files", {})
    inv.setdefault("folders", {})
    inv[item_type][item_uuid] = metadata
    save_local_inventory(project, inv)
    _fb_set(f"{inventory_path(project)}/{item_type}/{item_uuid}", metadata)
    log.debug(f"[Inventory] Added {item_type} uuid={item_uuid} to {project} "
              f"(local RAM+disk updated, Firebase SET queued/sent)")


def remove_from_inventory(project: str, item_uuid: str, item_type: str):
    log.debug(f"[Inventory] remove_from_inventory: project='{project}' type={item_type} uuid={item_uuid}")
    inv = get_local_inventory(project)
    existed = item_uuid in inv.get(item_type, {})
    inv.setdefault(item_type, {}).pop(item_uuid, None)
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
    inv = get_local_inventory(project)
    # FIX 2: snapshot before iterating
    for uid, meta in list(inv.get("folders", {}).items()):
        if meta.get("name") == folder_name and meta.get("parent_id") == parent_id:
            log.debug(f"[Inventory] _get_or_create_folder_uuid: found existing folder uuid={uid}")
            return uid
    new_uuid = str(uuid.uuid4())
    meta = {
        "name":        folder_name,
        "parent_id":   parent_id,
        "created_at":  _now_ts(),
        "modified_at": _now_ts(),
    }
    log.info(f"[Inventory] _get_or_create_folder_uuid: no existing folder found — creating new folder "
             f"'{folder_name}' uuid={new_uuid} under parent={parent_id} in '{project}'")
    add_to_inventory(project, new_uuid, "folders", meta)
    return new_uuid


def _collect_recursive_uuids(project: str, parent_uuid: str) -> list:
    result   = [parent_uuid]
    children = find_children_uuids(project, parent_uuid)
    for child in children:
        result.extend(_collect_recursive_uuids(project, child))
    log.debug(f"[Inventory] _collect_recursive_uuids({project}, {parent_uuid}): "
              f"{len(result)} total uuid(s) collected ({len(children)} direct children)")
    return result
