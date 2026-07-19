"""
vtest_race_suite.py
────────────────────
Virtual (simulated) validation of the three concurrency fixes:
  1. sync_engine/inventory.py   — save_local_inventory() disk-serialization race
  2. sync_engine/watcher.py     — _watchers dict race
  3. sync_engine/reconciliation.py — _RECONCILE_VERIFIED / _RECONCILE_LAST_RUN race

Run directly:  python3 vtest_race_suite.py
Exits non-zero if any test fails.
"""
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import traceback

RESULTS = []


def report(name, ok, detail=""):
    RESULTS.append((name, ok, detail))
    status = "PASS" if ok else "FAIL"
    print(f"[{status}] {name}" + (f" — {detail}" if detail else ""))


# ─────────────────────────────────────────────────────────────────────────
# Test 1: inventory.py concurrent add_to_inventory() race
# ─────────────────────────────────────────────────────────────────────────
def test_inventory_race():
    # Point SERVER_DIR at a scratch dir before importing config, so we never
    # touch/pollute the real Server/ folder.
    scratch = tempfile.mkdtemp(prefix="vtest_inventory_")
    os.environ["_VTEST_SCRATCH"] = scratch

    import sync_engine.config as config
    config.SERVER_DIR = __import__("pathlib").Path(scratch)

    from sync_engine import inventory

    # Reset module-level state in case another test imported it first
    inventory._inventory_ram.clear()
    inventory._inventory_dirty.clear()
    inventory._name_index.clear()
    inventory._inventory_locks.clear()

    project = "race_project"
    N_THREADS = 20
    N_PER_THREAD = 100
    errors = []

    def worker(tid):
        try:
            for i in range(N_PER_THREAD):
                uid = f"t{tid}_f{i}"
                inventory.add_to_inventory(
                    project, uid, "files",
                    {"name": uid, "parent_id": "root", "size": i}
                )
        except Exception as e:
            errors.append((tid, repr(e), traceback.format_exc()))

    threads = [threading.Thread(target=worker, args=(t,)) for t in range(N_THREADS)]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.time() - t0

    expected_total = N_THREADS * N_PER_THREAD
    ram_count = len(inventory.get_local_inventory(project)["files"])

    if errors:
        report("inventory: no RuntimeError during concurrent writes", False,
               f"{len(errors)} error(s), first: {errors[0][1]}")
        for tid, err, tb in errors[:3]:
            print(f"    thread {tid}: {err}")
    else:
        report("inventory: no RuntimeError during concurrent writes", True,
               f"{N_THREADS} threads x {N_PER_THREAD} writes, {elapsed:.2f}s, "
               f"{expected_total/elapsed:.0f} writes/sec")

    report("inventory: RAM count matches expected", ram_count == expected_total,
           f"expected={expected_total} got={ram_count}")

    # Force a synchronous flush and verify the on-disk file matches RAM
    inventory.flush_inventory_now(project)
    disk_path = inventory.local_inventory_path(project)
    with open(disk_path, "r", encoding="utf-8") as f:
        on_disk = json.load(f)
    disk_count = len(on_disk.get("files", {}))
    report("inventory: on-disk snapshot matches RAM after flush",
           disk_count == expected_total,
           f"expected={expected_total} got={disk_count}")

    shutil.rmtree(scratch, ignore_errors=True)


# ─────────────────────────────────────────────────────────────────────────
# Test 2: watcher.py concurrent start/stop race
# ─────────────────────────────────────────────────────────────────────────
def test_watcher_race():
    # Stub out the heavy dependencies watcher.py imports, so we can drive
    # _watchers / start_project_watcher / stop_project_watchers directly
    # without needing a real filesystem observer or sync_ops pipeline.
    import types

    fake_state = types.ModuleType("sync_engine.state")
    fake_state._is_receiver_path = lambda p: False
    fake_state._is_sender_uploading = lambda k: False
    fake_state._mark_sender_uploading = lambda k: None
    fake_state._unmark_sender_uploading = lambda k: None
    sys.modules["sync_engine.state"] = fake_state

    fake_sync_ops = types.ModuleType("sync_engine.sync_ops")
    fake_sync_ops.sync_create_folder = lambda *a, **k: None
    fake_sync_ops.sync_create_file = lambda *a, **k: None
    fake_sync_ops.sync_delete = lambda *a, **k: None
    sys.modules["sync_engine.sync_ops"] = fake_sync_ops

    # Force a fresh import of watcher.py against the stubs above
    for mod in ["sync_engine.watcher"]:
        if mod in sys.modules:
            del sys.modules[mod]
    from sync_engine import watcher

    watcher._watchers.clear()

    errors = []
    stop_flag = threading.Event()

    def starter():
        i = 0
        while not stop_flag.is_set():
            try:
                watcher.start_project_watcher(f"proj_{i % 50}", threading.Event())
            except Exception as e:
                errors.append(("starter", repr(e), traceback.format_exc()))
            i += 1

    def stopper():
        while not stop_flag.is_set():
            try:
                watcher.stop_project_watchers()
            except Exception as e:
                errors.append(("stopper", repr(e), traceback.format_exc()))

    threads = [
        threading.Thread(target=starter),
        threading.Thread(target=starter),
        threading.Thread(target=stopper),
        threading.Thread(target=stopper),
    ]
    for t in threads:
        t.start()
    time.sleep(3.0)
    stop_flag.set()
    for t in threads:
        t.join(timeout=5)

    # final cleanup — stop whatever's left running
    watcher.stop_project_watchers()

    if errors:
        report("watcher: no dict-mutation error during concurrent start/stop", False,
               f"{len(errors)} error(s), first: {errors[0][1]}")
        for src, err, tb in errors[:3]:
            print(f"    {src}: {err}")
    else:
        report("watcher: no dict-mutation error during concurrent start/stop", True,
               "3s of concurrent start/stop churn, clean")


# ─────────────────────────────────────────────────────────────────────────
# Test 3: reconciliation.py concurrent cache access race
# ─────────────────────────────────────────────────────────────────────────
def test_reconciliation_race():
    import sync_engine.reconciliation as reconciliation

    reconciliation._RECONCILE_VERIFIED.clear()
    reconciliation._RECONCILE_LAST_RUN.clear()

    errors = []
    stop_flag = threading.Event()
    project = "recon_project"

    def writer(tid):
        i = 0
        while not stop_flag.is_set():
            try:
                reconciliation._reconcile_cache_set(project, f"uuid_{tid}_{i % 200}", 1234.0 + i, 100 + i)
                if i % 7 == 0:
                    reconciliation._reconcile_cache_clear(project, f"uuid_{tid}_{i % 200}")
            except Exception as e:
                errors.append(("writer", repr(e), traceback.format_exc()))
            i += 1

    def pruner():
        # exercises the exact code path from run_reconciliation()'s
        # end-of-run prune loop, without needing a real Firebase/apply_ops
        remote_files = {f"uuid_0_{k}": {} for k in range(0, 200, 3)}
        while not stop_flag.is_set():
            try:
                with reconciliation._reconcile_state_lock:
                    proj_cache = reconciliation._RECONCILE_VERIFIED.get(project)
                    if proj_cache:
                        for stale_uuid in list(proj_cache.keys()):
                            if stale_uuid not in remote_files:
                                proj_cache.pop(stale_uuid, None)
            except Exception as e:
                errors.append(("pruner", repr(e), traceback.format_exc()))

    threads = [threading.Thread(target=writer, args=(t,)) for t in range(6)]
    threads.append(threading.Thread(target=pruner))
    for t in threads:
        t.start()
    time.sleep(3.0)
    stop_flag.set()
    for t in threads:
        t.join(timeout=5)

    if errors:
        report("reconciliation: no dict-mutation error during concurrent cache access", False,
               f"{len(errors)} error(s), first: {errors[0][1]}")
        for src, err, tb in errors[:3]:
            print(f"    {src}: {err}")
    else:
        report("reconciliation: no dict-mutation error during concurrent cache access", True,
               "3s of concurrent writer/pruner churn, clean")


# ─────────────────────────────────────────────────────────────────────────
# Throughput comparison: old (unlocked, synchronous) vs new (queued, batched)
# ─────────────────────────────────────────────────────────────────────────
def test_inventory_throughput_comparison():
    """Simulates the OLD synchronous-full-rewrite-per-write cost model
    against the NEW queued/batched model, using the same growing-inventory
    shape, to quantify the throughput claim made in the dev guide."""
    import sync_engine.config as config
    from sync_engine.indexed_store import IndexedDict

    # --- OLD model: full json.dumps() of the whole dict on every write ---
    old_index: dict = {}
    old_lock = threading.Lock()
    old_shelf = IndexedDict(key_fn=lambda m: (m.get("parent_id"), m.get("name")),
                             index=old_index, lock=old_lock)
    N = 3000
    t0 = time.time()
    for i in range(N):
        old_shelf[f"f{i}"] = {"name": f"f{i}", "parent_id": "root", "size": i}
        _ = json.dumps(dict(old_shelf), separators=(",", ":"))  # old: full rewrite every write
    old_elapsed = time.time() - t0

    # --- NEW model: batched — serialize once per N writes (debounce effect) ---
    new_index: dict = {}
    new_lock = threading.Lock()
    new_shelf = IndexedDict(key_fn=lambda m: (m.get("parent_id"), m.get("name")),
                             index=new_index, lock=new_lock)
    BATCH = 50  # approximates "however many writes land inside one debounce window"
    t0 = time.time()
    for i in range(N):
        new_shelf[f"f{i}"] = {"name": f"f{i}", "parent_id": "root", "size": i}
        if i % BATCH == 0:
            _ = json.dumps(dict(new_shelf), separators=(",", ":"))
    _ = json.dumps(dict(new_shelf), separators=(",", ":"))  # final flush
    new_elapsed = time.time() - t0

    speedup = old_elapsed / new_elapsed if new_elapsed > 0 else float("inf")
    report("inventory: batched model faster than per-write full-rewrite model",
           new_elapsed < old_elapsed,
           f"old={old_elapsed:.3f}s new={new_elapsed:.3f}s speedup={speedup:.1f}x "
           f"(N={N} writes, batch={BATCH})")


if __name__ == "__main__":
    print("=" * 70)
    print("VIRTUAL RACE-CONDITION TEST SUITE (simulated, pre-real-world)")
    print("=" * 70)

    test_inventory_race()
    test_watcher_race()
    test_reconciliation_race()
    test_inventory_throughput_comparison()

    print("=" * 70)
    n_pass = sum(1 for _, ok, _ in RESULTS if ok)
    n_fail = sum(1 for _, ok, _ in RESULTS if not ok)
    print(f"RESULT: {n_pass} passed, {n_fail} failed out of {len(RESULTS)}")
    print("=" * 70)
    sys.exit(1 if n_fail else 0)
