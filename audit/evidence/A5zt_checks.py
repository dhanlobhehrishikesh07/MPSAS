"""C5: checks from the full read of the fleet, lifecycle, logging and stop control files.
Real project code; Firebase calls are replaced by fakes; temporary folders, no network.
Run from the repository root:
    python audit/evidence/A5zt_checks.py
Needs watchdog and psutil. Level: simulated (Linux)."""
import json, os, sys, tempfile, time
from pathlib import Path
sys.dont_write_bytecode = True
sys.path.insert(0, os.getcwd())
import debug_logger as log


def drain_log():
    log.stop_dispatcher()
    out = []
    while not log.log_queue.empty():
        out.append(log.log_queue.get_nowait()["msg"])
    log.start_dispatcher()
    return out


def logger_names():
    drain_log()
    log.warning("probe-line")
    line = [m for m in drain_log() if "probe-line" in m][0]
    print("F-227 line written by this script:", line.split(" | ", 1)[1])


def queue_growth():
    for i in range(20000):
        log.debug("queue-probe %d", i)
    log.stop_dispatcher()
    print("F-228 entries left in log_queue with no window to read them:", log.log_queue.qsize())
    drain_log()


def guard_read_errors():
    from scl_handlers import _drain_wait as dw
    now = [0.0]

    def poller(ref):
        raise OSError("network unreachable")

    r = dw.stop_layer3("d", sender=lambda: None, poller=poller, setting=("seconds", 300.0),
                       status_reader=lambda: {"state": "DRAINING", "files_left": 3},
                       flag_writer=lambda: print("F-229 force flag written"),
                       clock=lambda: now[0], sleep=lambda s: now.__setitem__(0, now[0] + s))
    print("F-229 outcome", r["outcome"], "after", r["elapsed_s"], "s of a 300 s drain; local status says 3 files left")

    def sender():
        raise OSError("network unreachable")

    try:
        dw.stop_layer3("d", sender=sender, poller=poller, setting=("seconds", 30.0))
    except OSError as e:
        print("F-236 a failed send raises out of stop_layer3:", e)


def failed_stop_reported_ok():
    from icl_handlers import shutdown_server_instance as h

    class Done:
        def __init__(self, report):
            self.report, self.error, self.requests = report, None, 1
            import threading
            self.done = threading.Event()
            self.done.set()

    class TM:
        state = "RUNNING"

        def __init__(self, report):
            self.report = report

        def begin_stop(self, **kw):
            return Done(self.report)

    for name, rep in (("drain step failed", {"drain": {"error": "boom"}}),
                      ("pending save failed", {"drain": {"result": "deadline", "files_left": 2},
                                               "pending": {"error": "disk full"}})):
        print("F-230", name, "->", h.execute({}, TM(rep)))


def elapsed_after_stop():
    from sync_engine import stop_status as s
    tmp = Path(tempfile.mkdtemp())
    s.STATUS_PATH, s.FORCE_FLAG_PATH = tmp / "stop_status.json", tmp / "force_stop.flag"
    s.begin("DRAINING", 30)
    time.sleep(0.5)
    s.update(write=False, phase="draining", files_left=1)
    during = s.snapshot()["elapsed_s"]
    s.finish("STOPPED", "clean")
    print("F-231 elapsed_s while draining", during, "| after finish", s.snapshot()["elapsed_s"],
          "| in the file", s.read_file()["elapsed_s"])


def fleet():
    from sync_engine import fleet_client as f
    f.get_device_name = lambda: "me"
    f._get_server_now_ms = lambda: 100000.0
    f._fb_update = lambda *a: None          # the real helper swallows errors and returns None
    f._fb_transaction = lambda *a: None     # None means the write did not happen
    drain_log()
    ok = f.write_global_cooldown("p", 30, "429")
    f.init_fleet_quota("p")
    said = [m.split(" | ")[-1] for m in drain_log() if "broadcast:" in m or "ensured" in m]
    print("F-232 write_global_cooldown returned", ok, "| log:", said)

    db = {"Fleet/p/leases": {"b": {"tokens": 5, "last_heartbeat": 0}},
          "Fleet/p/leases/b": {"tokens": 5, "last_heartbeat": 0}, "Fleet/p/quota_tokens": 0}

    def get(path):
        v = db.get(path)
        if path == "Fleet/p/leases":
            v = {k: dict(x) for k, x in v.items()}
            db["Fleet/p/leases/b"] = {"tokens": 12, "last_heartbeat": 100000}   # b leases again now
        return v

    def txn(path, fn):
        db[path] = fn(db.get(path))
        return db[path]

    f._fb_get, f._fb_transaction = get, txn
    print("F-233 reclaimed", f.reclaim_stale_leases("p"), "| lease now", db["Fleet/p/leases/b"],
          "| pool", db["Fleet/p/quota_tokens"])


def settings():
    from sync_engine import engine_settings as es
    from scl_handlers import _drain_wait as dw
    p = Path(tempfile.mkdtemp()) / "engine_settings.json"
    es.SETTINGS_PATH = p
    p.write_text(json.dumps({"drain_mode": "until done", "drain_deadline_s": "90"}))
    drain_log()
    got = es.load()
    warned = [m for m in drain_log() if "EngineSettings" in m]
    print("F-234 two invalid values ->", got["drain_mode"], got["drain_deadline_s"], "| warnings:", len(warned))
    p.write_text('{"drain_deadline_s": Infinity}')
    print("F-235 engine deadline", es.resolve_drain()[0], "| guard wait limit", dw.wait_limit_s(dw.read_drain_setting(p)))


for check in (logger_names, queue_growth, guard_read_errors, failed_stop_reported_ok,
              elapsed_after_stop, fleet, settings):
    check()
