"""
sync_engine.inventory
────────────────────────
Layer L2 — Inventory index (one of the "3-index" system).

RAM-first, disk-backed cache of every project's file/folder listing, plus
every path-resolution helper that turns a UUID (or a not-yet-saved metadata
dict) into a local filesystem Path. This is the most frequently read/written
index in the whole engine, which is exactly why the plan calls it out as the
highest-value split.
"""
import json
import threading
from pathlib import Path

import debug_logger as log
from .config import SERVER_DIR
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
    with INVENTORY_FILE_LOCK:
        if p.exists():
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                log.debug(f"[Inventory] Cold-load from disk: {project} "
                          f"({len(data.get('files',{}))} files, {len(data.get('folders',{}))} folders)")
                return data
            except Exception as e:
                log.warning(f"[Inventory] Cache corrupted on disk: {e} — starting fresh")
    return {"files": {}, "folders": {}}

def get_local_inventory(project: str) -> dict:
    if project not in _inventory_ram:
        _inventory_ram[project] = _load_inventory_from_disk(project)
        _inventory_dirty[project] = False
    return _inventory_ram[project]

def save_local_inventory(project: str, inventory: dict):
    _inventory_ram[project] = inventory
    _inventory_dirty[project] = True
    p = local_inventory_path(project)
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        with INVENTORY_FILE_LOCK:
            p.write_text(json.dumps(inventory, separators=(",", ":")), encoding="utf-8")
        _inventory_dirty[project] = False
    except Exception as e:
        log.error(f"[Inventory] Disk flush failed (RAM is still current): {e}")

def add_to_inventory(project: str, item_uuid: str, item_type: str, metadata: dict):
    inv = get_local_inventory(project)
    inv.setdefault("files", {})
    inv.setdefault("folders", {})
    inv[item_type][item_uuid] = metadata
    save_local_inventory(project, inv)
    _fb_set(f"{inventory_path(project)}/{item_type}/{item_uuid}", metadata)
    log.debug(f"[Inventory] Added {item_type} uuid={item_uuid} to {project}")


def remove_from_inventory(project: str, item_uuid: str, item_type: str):
    inv = get_local_inventory(project)
    inv.setdefault(item_type, {}).pop(item_uuid, None)
    save_local_inventory(project, inv)
    _fb_delete(f"{inventory_path(project)}/{item_type}/{item_uuid}")
    log.debug(f"[Inventory] Removed {item_type} uuid={item_uuid} from {project}")


def get_inventory_item(project: str, item_uuid: str) -> dict | None:
    inv = get_local_inventory(project)
    return inv.get("files", {}).get(item_uuid) or inv.get("folders", {}).get(item_uuid)


def uuid_to_local_path(project: str, item_uuid: str) -> Path | None:
    inv = get_local_inventory(project)
    return _uuid_to_local_path_from_inv(project, item_uuid, inv)


def _uuid_to_local_path_from_inv(project: str, item_uuid: str, inv: dict) -> Path | None:
    item = inv.get("files", {}).get(item_uuid) or inv.get("folders", {}).get(item_uuid)
    if not item:
        return None
    parts   = [item.get("name", "")]
    parent_id = item.get("parent_id", "root")
    visited = set()
    while parent_id and parent_id != "root":
        if parent_id in visited:
            break
        visited.add(parent_id)
        folder = inv.get("folders", {}).get(parent_id)
        if not folder:
            break
        parts.append(folder.get("name", ""))
        parent_id = folder.get("parent_id", "root")
    parts.reverse()
    return SERVER_DIR / project / Path(*parts) if parts else None


def find_children_uuids(project: str, folder_uuid: str) -> list:
    inv    = get_local_inventory(project)
    result = []
    # FIX 2: snapshot both dicts before iterating to avoid "dict changed size" error
    all_items = list({**inv.get("files", {}), **inv.get("folders", {})}.items())
    for uid, meta in all_items:
        if meta.get("parent_id") == folder_uuid:
            result.append(uid)
    return result


def uuid_to_local_path_from_meta(project: str, item_uuid: str, meta: dict) -> Path | None:
    inv   = get_local_inventory(project)
    parts = [meta.get("name", item_uuid)]
    parent_id = meta.get("parent_id", "root")
    visited = set()
    while parent_id and parent_id != "root":
        if parent_id in visited:
            break
        visited.add(parent_id)
        folder = inv.get("folders", {}).get(parent_id)
        if not folder:
            break
        parts.append(folder.get("name", ""))
        parent_id = folder.get("parent_id", "root")
    parts.reverse()
    if not parts:
        return None
    return SERVER_DIR / project / Path(*parts)

def _get_or_create_folder_uuid(project: str, folder_name: str, parent_id: str) -> str:
    inv = get_local_inventory(project)
    # FIX 2: snapshot before iterating
    for uid, meta in list(inv.get("folders", {}).items()):
        if meta.get("name") == folder_name and meta.get("parent_id") == parent_id:
            return uid
    new_uuid = str(uuid.uuid4())
    meta = {
        "name":        folder_name,
        "parent_id":   parent_id,
        "created_at":  _now_ts(),
        "modified_at": _now_ts(),
    }
    add_to_inventory(project, new_uuid, "folders", meta)
    return new_uuid

def _collect_recursive_uuids(project: str, parent_uuid: str) -> list:
    result   = [parent_uuid]
    children = find_children_uuids(project, parent_uuid)
    for child in children:
        result.extend(_collect_recursive_uuids(project, child))
    return result

