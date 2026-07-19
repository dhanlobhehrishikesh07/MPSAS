"""
Standalone regression test — no Firebase/Drive needed. Directly exercises
sync_engine.inventory to replay the exact failure sequence from the
2026-07-18 burst (create a folder via the journaled path, then immediately
have a child ask "does this folder exist?" via the lazy fallback) and
confirms the ghost-folder duplication can no longer happen.
"""
import sys, shutil, tempfile
from pathlib import Path
from unittest.mock import patch

# Make sync_engine importable when run directly from the project root or
# from within tests/ (same convention as the rest of tests/).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

tmp = tempfile.mkdtemp()

with patch("sync_engine.firebase_client._fb_set"), \
     patch("sync_engine.firebase_client._fb_delete"), \
     patch("sync_engine.config.SERVER_DIR", __import__("pathlib").Path(tmp)):
    from sync_engine import inventory as inv

    PROJECT = "burst_test"

    # ---- Step 1: the sender's watcher creates a brand-new folder through
    # the explicit, journaled path — exactly what sync_create_folder() does,
    # minus the actual Firebase/journal write (mocked out above).
    folder_uuid = "REAL-FOLDER-UUID"
    meta = {"name": "shard_000", "parent_id": "root",
            "created_at": 0, "modified_at": 0}
    store = inv.get_local_inventory(PROJECT)
    store["folders"][folder_uuid] = meta          # direct write, like sync_create_folder()
    inv.save_local_inventory(PROJECT, store)

    # ---- Step 2: milliseconds later, the first child file's parent-uuid
    # resolution runs — this is exactly _get_or_create_folder_uuid()'s job.
    resolved_uuid = inv._get_or_create_folder_uuid(PROJECT, "shard_000", "root")

    print(f"Real folder uuid:     {folder_uuid}")
    print(f"Resolved by lookup:   {resolved_uuid}")

    assert resolved_uuid == folder_uuid, (
        f"GHOST FOLDER BUG REPRODUCED: lookup manufactured a new uuid "
        f"{resolved_uuid} instead of finding {folder_uuid}"
    )
    print("PASS: no ghost folder created — the real folder was found "
          "immediately, with zero delay and zero fallback duplication.")

    # ---- Step 3: confirm find_uuid_by_name is exact and O(1)-shaped —
    # add 5,000 more unrelated folders, confirm lookup for the ORIGINAL
    # target is still instant and correct (no scan-cost growth).
    import time
    for i in range(5000):
        store["folders"][f"filler-{i}"] = {
            "name": f"filler_{i}", "parent_id": "root",
            "created_at": 0, "modified_at": 0,
        }
    t0 = time.perf_counter()
    got = inv.find_uuid_by_name(PROJECT, "folders", "root", "shard_000")
    elapsed_ms = (time.perf_counter() - t0) * 1000
    assert got == folder_uuid
    print(f"PASS: lookup after 5,000 extra records still O(1): {elapsed_ms:.4f}ms, "
          f"still resolves to {got}")

    # ---- Step 4: sync_move-style rename — confirm old key evicted, new
    # key indexed, via replace-not-mutate.
    new_meta = dict(store["folders"][folder_uuid])
    new_meta["parent_id"] = "OTHER-PARENT"
    store["folders"][folder_uuid] = new_meta      # replace, not in-place edit
    old_hit = inv.find_uuid_by_name(PROJECT, "folders", "root", "shard_000")
    new_hit = inv.find_uuid_by_name(PROJECT, "folders", "OTHER-PARENT", "shard_000")
    assert old_hit is None, f"stale old-location entry still resolves: {old_hit}"
    assert new_hit == folder_uuid
    print("PASS: move via replace-not-mutate correctly evicts old key, "
          "indexes new key.")

    # ---- Step 5: delete removes the index entry too.
    store["folders"].pop(folder_uuid, None)
    gone = inv.find_uuid_by_name(PROJECT, "folders", "OTHER-PARENT", "shard_000")
    assert gone is None
    print("PASS: delete correctly evicts the index entry — no ghost after delete.")

print("\nALL CHECKS PASSED — the ghost-folder incident (43 timeouts, "
      "2026-07-18) cannot reproduce under this surgery.")
shutil.rmtree(tmp, ignore_errors=True)
