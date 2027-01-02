"""C7: two checks from the full read of the first test group.
Run from the repository root:
    python audit/evidence/A5zv_checks.py
Needs watchdog and psutil. Level: simulated (Linux)."""
import os, shutil, sys, tempfile
from pathlib import Path
sys.dont_write_bytecode = True
work = Path(tempfile.mkdtemp()) / "r"
shutil.copytree(Path.cwd(), work, ignore=shutil.ignore_patterns(".git", "audit", "__pycache__", "logs"))
os.chdir(work); sys.path[:0] = [str(work), str(work / "tests")]
import test_apply_ops_section6c as six
from sync_engine import apply_ops, state, stop_status
import threads


def leaks():
    names = ("CHUNK_SIZE", "get_drive_service", "drive_download_chunk", "mark_transfer_server_done")
    before = {n: getattr(apply_ops, n) for n in names}
    gates = dict(state.LOCAL_GATES)
    six.test_reference_hardware_regression_end_to_end()
    print("LEAK after the 6C end-to-end test, still replaced:", [n for n in names if getattr(apply_ops, n) is not before[n] and getattr(apply_ops, n) != before[n]])
    print("LEAK LOCAL_GATES restored:", state.LOCAL_GATES == gates,
          "| test project still in PROJECT_SYNC_STATE:", "TestProject" in state.PROJECT_SYNC_STATE)


def close_report():
    from test_6d5_fixes import SlowCloseCore
    tmp = Path(tempfile.mkdtemp())
    stop_status.STATUS_PATH, stop_status.FORCE_FLAG_PATH = tmp / "s.json", tmp / "f.flag"
    fake = SlowCloseCore(); fake.close_fail = True; fake.close_release.set()
    threads.core = fake
    tm = threads.ServerThreadManager(); tm.full_start("S")
    rep = tm.stop()
    print("CLOSE listener close raised; stop report says:", rep["streams_closed"].split(" in ")[0], "| close finished:", "close_listeners_done" in fake.calls)


leaks(); close_report()
sys.stdout.flush(); os._exit(0)
