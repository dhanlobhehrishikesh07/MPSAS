"""
tests/test_thread_registry.py
──────────────────────────────
Unit tests for Section 1A (MPSAS_Phase1_Developer_Guide.docx):
sync_engine.thread_registry.ThreadRegistry.

Per the guide's Acceptance Check, this must pass standalone with no
other module changed — it only imports thread_registry.py and stdlib
threading, and exercises register/unregister/list-active/count-active
under real concurrent access (actual threads, not mocks).

Standalone script (no pytest dependency), same convention as
tests/test_pool_split_section5c_i.py:
    python tests/test_thread_registry.py
Exits non-zero if any assertion fails, prints PASS/FAIL per test.
"""
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_engine.thread_registry import ThreadRegistry, RUNNING, DONE, FAILED  # noqa: E402


# ══════════════════════════════════════════════════════════════════════════
# Basic register / unregister / list-active / count-active
# ══════════════════════════════════════════════════════════════════════════

def test_register_returns_unique_handle_ids():
    reg = ThreadRegistry()
    t = threading.Thread(target=lambda: None)
    h1 = reg.register(t, "pool_a")
    h2 = reg.register(t, "pool_a")
    assert h1 != h2
    reg.unregister(h1)
    reg.unregister(h2)


def test_register_defaults_to_running_and_is_listed_active():
    reg = ThreadRegistry()
    t = threading.Thread(target=lambda: None)
    h = reg.register(t, "pool_a")
    active = reg.list_active()
    assert len(active) == 1
    assert active[0]["handle_id"] == h
    assert active[0]["pool_name"] == "pool_a"
    assert active[0]["status"] == RUNNING
    assert active[0]["thread"] is t
    assert reg.count_active() == 1
    reg.unregister(h)


def test_unregister_removes_from_active_and_all():
    reg = ThreadRegistry()
    t = threading.Thread(target=lambda: None)
    h = reg.register(t, "pool_a")
    reg.unregister(h)
    assert reg.count_active() == 0
    assert reg.list_active() == []
    assert reg.list_all() == []


def test_unregister_unknown_handle_is_a_no_op_not_an_error():
    reg = ThreadRegistry()
    reg.unregister("does-not-exist-1")  # must not raise


def test_set_status_moves_handle_out_of_active():
    reg = ThreadRegistry()
    t = threading.Thread(target=lambda: None)
    h = reg.register(t, "pool_a")
    reg.set_status(h, DONE)
    assert reg.count_active() == 0
    assert reg.list_active() == []
    all_handles = reg.list_all()
    assert len(all_handles) == 1
    assert all_handles[0]["status"] == DONE
    reg.unregister(h)


def test_set_status_on_unregistered_handle_is_a_no_op_not_an_error():
    reg = ThreadRegistry()
    reg.set_status("does-not-exist-2", FAILED)  # must not raise


def test_set_status_rejects_invalid_status():
    reg = ThreadRegistry()
    t = threading.Thread(target=lambda: None)
    h = reg.register(t, "pool_a")
    try:
        reg.set_status(h, "bogus")
        raised = False
    except ValueError:
        raised = True
    assert raised, "set_status must reject a status outside VALID_STATUSES"
    reg.unregister(h)


def test_pool_name_is_free_form_and_preserved():
    reg = ThreadRegistry()
    t = threading.Thread(target=lambda: None)
    h = reg.register(t, "download_pool")
    assert reg.list_active()[0]["pool_name"] == "download_pool"
    reg.unregister(h)


def test_start_time_is_monotonic_and_increasing():
    reg = ThreadRegistry()
    t1 = threading.Thread(target=lambda: None)
    t2 = threading.Thread(target=lambda: None)
    h1 = reg.register(t1, "pool_a")
    time.sleep(0.01)
    h2 = reg.register(t2, "pool_a")
    recs = {r["handle_id"]: r for r in reg.list_all()}
    assert recs[h2]["start_time"] > recs[h1]["start_time"]
    reg.unregister(h1)
    reg.unregister(h2)


def test_two_registries_are_fully_independent():
    reg_a = ThreadRegistry()
    reg_b = ThreadRegistry()
    t = threading.Thread(target=lambda: None)
    reg_a.register(t, "pool_a")
    assert reg_a.count_active() == 1
    assert reg_b.count_active() == 0


# ══════════════════════════════════════════════════════════════════════════
# Concurrent access — real threads, not mocks (per the guide's Acceptance
# Check wording)
# ══════════════════════════════════════════════════════════════════════════

def test_concurrent_register_from_many_real_threads_no_lost_updates():
    reg = ThreadRegistry()
    n = 50
    handle_ids = []
    ids_lock = threading.Lock()
    barrier = threading.Barrier(n)

    def worker():
        barrier.wait()  # maximize actual concurrent overlap on register()
        t = threading.Thread(target=lambda: None)
        h = reg.register(t, "burst_pool")
        with ids_lock:
            handle_ids.append(h)

    threads = [threading.Thread(target=worker) for _ in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)

    assert len(handle_ids) == n
    assert len(set(handle_ids)) == n, "concurrent register() produced duplicate handle_ids"
    assert reg.count_active() == n
    for h in handle_ids:
        reg.unregister(h)
    assert reg.count_active() == 0


def test_concurrent_register_and_unregister_settles_correctly():
    reg = ThreadRegistry()
    n = 40
    handle_ids = [None] * n
    done_registering = threading.Event()

    def register_worker(i):
        t = threading.Thread(target=lambda: None)
        handle_ids[i] = reg.register(t, "burst_pool")

    reg_threads = [threading.Thread(target=register_worker, args=(i,)) for i in range(n)]
    for t in reg_threads:
        t.start()
    for t in reg_threads:
        t.join(timeout=5)
    done_registering.set()

    assert reg.count_active() == n

    def unregister_worker(i):
        reg.unregister(handle_ids[i])

    unreg_threads = [threading.Thread(target=unregister_worker, args=(i,)) for i in range(n)]
    for t in unreg_threads:
        t.start()
    for t in unreg_threads:
        t.join(timeout=5)

    assert reg.count_active() == 0
    assert reg.list_active() == []
    assert reg.list_all() == []


def test_concurrent_list_active_never_sees_a_torn_record():
    # While registrations are flying in on other threads, every record
    # list_active() returns must be a fully-formed dict (register() only
    # inserts under the lock, so a reader can never observe a partially
    # written record) — this is the concurrency property the guide's
    # Acceptance Check is actually checking for.
    reg = ThreadRegistry()
    stop = threading.Event()
    errors = []

    def writer():
        i = 0
        while not stop.is_set():
            t = threading.Thread(target=lambda: None)
            h = reg.register(t, "burst_pool")
            reg.unregister(h)
            i += 1

    def reader():
        while not stop.is_set():
            try:
                for rec in reg.list_active():
                    assert set(rec.keys()) == {"handle_id", "thread", "pool_name",
                                                "start_time", "status"}
                    assert rec["status"] == RUNNING
            except Exception as e:  # pragma: no cover - failure path
                errors.append(e)

    writers = [threading.Thread(target=writer) for _ in range(4)]
    readers = [threading.Thread(target=reader) for _ in range(4)]
    for t in writers + readers:
        t.start()
    time.sleep(0.3)
    stop.set()
    for t in writers + readers:
        t.join(timeout=5)

    assert not errors, f"reader(s) observed a torn/invalid record: {errors}"


TESTS = [
    test_register_returns_unique_handle_ids,
    test_register_defaults_to_running_and_is_listed_active,
    test_unregister_removes_from_active_and_all,
    test_unregister_unknown_handle_is_a_no_op_not_an_error,
    test_set_status_moves_handle_out_of_active,
    test_set_status_on_unregistered_handle_is_a_no_op_not_an_error,
    test_set_status_rejects_invalid_status,
    test_pool_name_is_free_form_and_preserved,
    test_start_time_is_monotonic_and_increasing,
    test_two_registries_are_fully_independent,
    test_concurrent_register_from_many_real_threads_no_lost_updates,
    test_concurrent_register_and_unregister_settles_correctly,
    test_concurrent_list_active_never_sees_a_torn_record,
]


def main():
    failures = 0
    for t in TESTS:
        try:
            t()
            print(f"PASS  {t.__name__}")
        except AssertionError as e:
            failures += 1
            print(f"FAIL  {t.__name__}: {e}")
        except Exception as e:
            failures += 1
            print(f"ERROR {t.__name__}: {type(e).__name__}: {e}")
    print(f"\n{len(TESTS) - failures}/{len(TESTS)} passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
