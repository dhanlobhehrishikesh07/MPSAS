"""
Real concurrency regression test — spins up actual OS threads hitting
_get_or_create_folder_uuid() for the SAME not-yet-existing folder at the
same instant, the exact shape of a 5-way parallel upload burst landing in
one brand-new subfolder. Proves the duplicate-folder race is closed, not
just the stale-index trigger the first pass of the surgery closed.
"""
import sys, shutil, tempfile, threading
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

    PROJECT = "race_test"
    N_THREADS = 25

    results = [None] * N_THREADS
    barrier = threading.Barrier(N_THREADS)

    def worker(i):
        barrier.wait()  # line every thread up, release them at the same instant
        results[i] = inv._get_or_create_folder_uuid(PROJECT, "same_new_folder", "root")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(N_THREADS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    unique_uuids = set(results)
    print(f"{N_THREADS} threads raced to create the same folder simultaneously.")
    print(f"Unique folder UUIDs produced: {len(unique_uuids)}")
    assert len(unique_uuids) == 1, (
        f"RACE REPRODUCED: {len(unique_uuids)} different folder UUIDs created "
        f"for the same (name, parent) under concurrent load: {unique_uuids}"
    )

    store = inv.get_local_inventory(PROJECT)
    matching_folders = [
        uid for uid, meta in store["folders"].items()
        if meta.get("name") == "same_new_folder" and meta.get("parent_id") == "root"
    ]
    print(f"Folders actually stored in inventory matching that name+parent: {len(matching_folders)}")
    assert len(matching_folders) == 1, (
        f"GHOST FOLDER(S): {len(matching_folders)} folder records exist for one logical "
        f"folder — {matching_folders}"
    )
    print("PASS: exactly one folder created under 25-way concurrent load. Race closed.")

    # Second race: brand-new PROJECT touched by many threads at once (cold-load race)
    PROJECT2 = "cold_load_race_test"
    results2 = [None] * N_THREADS
    barrier2 = threading.Barrier(N_THREADS)

    def worker2(i):
        barrier2.wait()
        results2[i] = id(inv.get_local_inventory(PROJECT2)["folders"])

    threads2 = [threading.Thread(target=worker2, args=(i,)) for i in range(N_THREADS)]
    for t in threads2:
        t.start()
    for t in threads2:
        t.join()

    unique_shelf_objs = set(results2)
    print(f"Unique 'folders' shelf objects seen across {N_THREADS} threads on first "
          f"touch of a brand-new project: {len(unique_shelf_objs)}")
    assert len(unique_shelf_objs) == 1, (
        "COLD-LOAD RACE REPRODUCED: threads built/received different shelf objects "
        "for the same brand-new project — later writers could silently disagree "
        "about which lock/index is authoritative."
    )
    print("PASS: cold-load race closed — every thread got the same shelf pair.")

print("\nALL CONCURRENCY CHECKS PASSED.")
shutil.rmtree(tmp, ignore_errors=True)
