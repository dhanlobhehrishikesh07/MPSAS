"""C4: checks from the full read of the state and gate files. Real engine code, temporary folders,
no network. Run from the repository root:
    python audit/evidence/A5zs_checks.py
Needs watchdog and psutil. Level: simulated (Linux)."""
import logging, os, sys, tempfile, threading, time
from pathlib import Path
sys.dont_write_bytecode = True
sys.path.insert(0, os.getcwd())
import debug_logger

SEEN = []


class Keep(logging.Handler):
    def emit(self, record):
        SEEN.append(record.getMessage())


debug_logger.logger.addHandler(Keep())
from sync_engine import state as ST, apply_ops as AO, worker_pool as WP, gate as G, thread_registry as TR


def thread_start_failure():
    reg = TR.ThreadRegistry()
    pool = WP.ElasticWorkerPool("p", 1, registry=reg)
    real_start = threading.Thread.start

    def no_new_thread(self):
        raise RuntimeError("can't start new thread")

    threading.Thread.start = no_new_thread
    try:
        pool.resize(4)
        error = "none"
    except RuntimeError as e:
        error = str(e)
    finally:
        threading.Thread.start = real_start
    alive = lambda: sum(h["thread"].is_alive() for h in reg.list_all())
    print("F-219 resize(4) raised:", error)
    print("F-219 limit", pool.current_limit, "| workers counted", pool.worker_count, "| threads alive", alive())
    pool.resize(4)
    print("F-219 after resize(4) again, threads working: counted", pool.worker_count, "alive", alive())
    pool.reopen()
    print("F-219 after reopen(): counted", pool.worker_count, "alive", alive())
    pool.shutdown(deadline_s=1, grace_s=0.5)


def receiver_mark():
    tmp = Path(tempfile.mkdtemp())
    a, b = tmp / "a.txt", tmp / "b.txt"
    a.write_text("x")
    paths = []
    AO.uuid_to_local_path = lambda project, uid: paths.pop(0)     # asked for old path, then new
    AO.get_inventory_item = lambda *args: None

    def move(old, new):
        paths[:] = [old, new]
        AO._apply_move("p", "u1", {"new_parent_uuid": "root"})

    move(a, b)                               # a -> b at t=0
    first = (a.exists(), b.exists())
    time.sleep(1.5)
    move(b, a)                               # b -> a at t=1.5, marks both again
    print("F-220 marked right after the second move: a", ST._is_receiver_path(a), "| b", ST._is_receiver_path(b))
    time.sleep(0.8)                          # t=2.3: only 0.8 s after the second move
    print("F-220 both moves done:", first == (False, True) and a.exists())
    print("F-220 marks 0.8 s after the second move (2 s wanted): a", ST._is_receiver_path(a),
          "| b", ST._is_receiver_path(b))


def clock_set_back():
    calls = []

    class Root:
        def after(self, ms, cb):
            calls.append(1)

    ST.set_gui_root(Root())
    ST.set_gui_callback(lambda: None)
    real = time.time
    ST._fire_gui_update()
    ST.time.time = lambda: real() - 3600      # computer clock set back one hour
    try:
        for _ in range(3):
            time.sleep(0.6)
            ST._fire_gui_update()
    finally:
        ST.time.time = real
    print("F-221 refreshes scheduled for 4 requests spaced 0.6 s:", len(calls))


def cooldown_p95():
    g = G.Gate("bandwidth", 1, 16, window_size=20, cooldown_ticks=3, latency_threshold_ms=5000)
    for _ in range(20):
        g.record_sample(True, 20000)
    g.evaluate()
    for _ in range(20):
        g.record_sample(True, 100)
    g.evaluate()
    print("F-222 every sample in the window is 0.1 s; estimate during cooldown:",
          g.current_p95_latency_seconds(), "s")


def import_cycle():
    hits = [m for m in SEEN if "could not import get_gate4_limit" in m]
    print("F-223 import fallback taken while importing sync_engine:", len(hits))
    print("F-157 startup log says nothing submits:", any("Nothing submits to it yet" in m for m in SEEN))


thread_start_failure()
receiver_mark()
clock_set_back()
cooldown_p95()
import_cycle()
