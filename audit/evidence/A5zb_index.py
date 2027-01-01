"""A5 part 27: two inventory entries with the same name in the same folder, then one is removed.
Real inventory functions; Firebase and disk are not touched.
Run from the repository root: python audit/evidence/A5zb_index.py"""
import pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))
import sync_engine.inventory as iv

iv._fb_set = iv._fb_delete = lambda *a: None
iv.save_local_inventory = lambda p, i: None
P = "A5zb-no-such-project"
for uid in ("from-device-1", "from-device-2"):
    iv.add_to_inventory(P, uid, "files", {"name": "report.txt", "parent_id": "root"})
print("both stored, lookup by name gives:", iv.find_uuid_by_name(P, "files", "root", "report.txt"))
iv.remove_from_inventory(P, "from-device-1", "files")
print("after removing device 1's entry, entries left:", list(iv.get_local_inventory(P)["files"]))
print("lookup by name gives:", iv.find_uuid_by_name(P, "files", "root", "report.txt"))
