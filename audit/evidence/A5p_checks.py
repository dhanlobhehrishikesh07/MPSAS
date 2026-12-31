"""A5 part 16: a file that the start-up scan fails on, and what the next start does with it.
Real catch_up, watcher, inventory and run_state code; Drive and Firebase are faked.
Run from the repository root: python audit/evidence/A5p_checks.py"""
import pathlib, sys, tempfile, time

ROOT = pathlib.Path.cwd()
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]
from test_catch_up import _Scan, _published
from sync_engine import catch_up, run_state, sync_ops

run_state.RUN_STATE_PATH = pathlib.Path(tempfile.mkdtemp()) / "run_state.json"

with _Scan("a5p") as env:
    env._set(catch_up, SLACK_S=0.0)
    env.mk("sub/lost.bin")            # created while the engine was off
    time.sleep(0.2)

    real_ref = sync_ops._fb_ref

    class Down:
        def update(self, payload):
            raise ConnectionError("Firebase write failed (faked)")

    run_state.begin_run("S")
    time.sleep(0.2)
    sync_ops._fb_ref = lambda path: Down()
    first = env.scan(since=0.0)
    env.settle()
    run_state.end_run(first["complete"])
    print("run 1:", {k: first[k] for k in ("examined", "dispatched", "errors", "complete")},
          "published", _published(env.sink))

    sync_ops._fb_ref = real_ref       # the network is back
    info = run_state.begin_run("S")
    second = env.scan(since=info["scan_since"])
    env.settle()
    print("run 2:", {k: second[k] for k in ("examined", "older_skipped", "dispatched", "errors", "complete")},
          "published", _published(env.sink))

    third = env.scan(since=info["scan_since"], mode="all")
    env.settle()
    print("control, scan mode 'all':", {"dispatched": third["dispatched"]}, "published", _published(env.sink))
