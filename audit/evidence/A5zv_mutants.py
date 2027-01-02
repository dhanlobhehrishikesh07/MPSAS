"""C7: does each test fail when the behaviour it protects is broken?
Each mutant is one change to a temporary copy of the code; the related test file is run on it.
Run from the repository root:
    xvfb-run -a python audit/evidence/A5zv_mutants.py
Needs pytest, tkinter, watchdog, psutil. Level: simulated (Linux)."""
import os, re, shutil, subprocess, sys, tempfile
from pathlib import Path
ROOT = Path.cwd()
A, T, C, I, G = ("sync_engine/apply_ops.py", "threads.py", "sync_engine/calibration.py",
                 "sync_engine/infra_stream.py", "gui_stop_controller.py")
F6, S1F, S1I, S6C, STG, CAL = ("test_6d5_fixes", "test_apply_ops_section1f", "test_apply_ops_section1i",
                              "test_apply_ops_section6c", "test_apply_ops_staging", "test_calibration_section5a")
M = [  # id, behaviour broken, file, old, new, test file
 ("M01", "listener close runs on the stop thread", T, 'report["streams"] = self._start_stream_closer()', 'core.close_listeners()', F6),
 ("M02", "stop does not wait for the listener close", T, 't.join(timeout=self.STREAM_CLOSE_JOIN_S)', 't.join(timeout=0)', F6),
 ("M03", "stop waits for a stuck close with no limit", T, 't.join(timeout=self.STREAM_CLOSE_JOIN_S)', 't.join()', F6),
 ("M04", "close_listeners rebinds the shared list", I, '    _active_listeners.clear()\n', '    globals()["_active_listeners"] = []\n', F6),
 ("M05", "a second Start click starts again", G, 'if h is not None and not h.done.is_set():\n                return h', 'if False:\n                return h', F6),
 ("M06", "finished start handed out every time", G, 'and h is not self._start_reported', '', F6),
 ("M07", "0 files left shown while doors close", G, 'elif phase in ("", "intake_closed"):', 'elif phase == "never":', F6),
 ("M08", "download started as a raw thread", A, 'accepted = DOWNLOAD_POOL.submit(\n', 'accepted = (lambda fn, *a: threading.Thread(target=fn, args=a).start() or True)(\n', S1F),
 ("M09", "ready event not created before submit", A, '    get_or_create_ready_event(file_uuid)\n\n    # [Section 1F]', '\n    # [Section 1F]', S1F),
 ("M10", "chunks not bounded by the chunk pool", A, 'DOWNLOAD_CHUNK_POOL.submit(_dispatch_chunk, i, g, h)', 'threading.Thread(target=_dispatch_chunk, args=(i, g, h)).start()', S1I),
 ("M11", "chunk pool resize does nothing", A, 'return DOWNLOAD_CHUNK_POOL.resize(new_limit)', 'return DOWNLOAD_CHUNK_POOL.current_limit', S1I),
 ("M12", "retry limit raised by one", A, '    for attempt in range(1, MAX_CHUNK_RETRY_ATTEMPTS + 1):\n        if not os.path.isdir', '    MAX_CHUNK_RETRY_ATTEMPTS = globals()["MAX_CHUNK_RETRY_ATTEMPTS"] + 1\n    for attempt in range(1, MAX_CHUNK_RETRY_ATTEMPTS + 1):\n        if not os.path.isdir', S6C),
 ("M13", "no fast exit when the folder is gone", A, 'if not os.path.isdir(parent_dir):', 'if False:', S6C),
 ("M14", "constant delay instead of backoff", A, 'CHUNK_RETRY_BASE_DELAY_SECONDS * (2 ** (attempt - 1)))\n            log.warning', 'CHUNK_RETRY_BASE_DELAY_SECONDS)\n            log.warning', S6C),
 ("M15", "a failure reported on every attempt", A, '            delay = min(CHUNK_RETRY_MAX_DELAY_SECONDS,', '            report_chunk_result("disk_io", False, 0.0)\n            delay = min(CHUNK_RETRY_MAX_DELAY_SECONDS,', S6C),
 ("M16", "successful write not reported", A, 'report_chunk_result("disk_io", True, write_latency_ms)', 'pass', S6C),
 ("M17", "chunks written under the real name", A, 'staging_path = _staging_path(local_path)\n', 'staging_path = local_path\n', STG),
 ("M18", "renamed before the checksum is checked", A, '            actual_hash = _sha256(staging_path)\n', '            os.replace(str(staging_path), str(local_path)); os.replace(str(local_path), str(staging_path))\n            actual_hash = _sha256(staging_path)\n', STG),
 ("M19", "whole-file checksum ignored", A, 'if actual_hash == expected_hash:', 'if True:', STG),
 ("M20", "corrupt staging file kept", A, '            os.remove(staging_path)\n', '            pass\n', STG),
 ("M21", "corrupt file stays in the inventory", A, 'inv.get("files", {}).pop(file_uuid, None)\n        save_local_inventory', 'save_local_inventory', STG),
 ("M22", "no retry after corruption", A, 'if attempts <= MAX_CORRUPTION_RETRIES:', 'if False:', STG),
 ("M23", "retry limit removed", A, 'if attempts <= MAX_CORRUPTION_RETRIES:', 'if True:', STG),
 ("M24", "floor equals ceiling (the old bug)", C, 'floor = min(observed_min, invariant_ceiling)', 'floor = ceiling', CAL),
 ("M25", "measured minimum ignored", C, 'floor = min(observed_min, invariant_ceiling)', 'floor = invariant_ceiling', CAL),
 ("M26", "one sample counts as stable", C, 'if len(samples) < 2:\n        return False\n    mean', 'if len(samples) < 2:\n        return True\n    mean', CAL),
 ("M27", "noisy samples count as stable", C, 'return cv <= cv_threshold', 'return True', CAL),
 ("M28", "probe size fixed at 2 MB", C, 'return max(1, CHUNK_SIZE // (1024 * 1024))', 'return 2', CAL),
 ("M29", "disk baseline returns nothing", C, 'def _sample_disk_baseline(', 'def _sample_disk_baseline(test_mb=0):\n    return 0.0, [], 0.0\n\n\ndef _unused_disk_baseline(', CAL),
]


M += [
 ("M30", "Force stop button back in the crowded header row", "gui.py",
  ('_btn(self._force_row, "\u26a1  Force stop"', 'self._btn_force.pack(side="right", padx=4)'),
  ('_btn(r, "\u26a1  Force stop"', 'self._btn_force.pack(side="left", padx=4)'), F6),
 ("M31", "window Start runs the start on the window thread", "gui.py",
  'self._ctrl.click_start(name)\n', 'tm.thread_manager.full_start(name)\n', F6),
]


def run(mid, what, rel, old, new, test):
    d = Path(tempfile.mkdtemp()) / "r"
    shutil.copytree(ROOT, d, ignore=shutil.ignore_patterns(".git", "audit", "__pycache__", "logs"))
    p = d / rel
    s = p.read_bytes().decode("utf-8")
    nl = "\r\n" if "\r\n" in s else "\n"
    s = s.replace("\r\n", "\n")
    for o, n in (zip(old, new) if isinstance(old, tuple) else [(old, new)]):
        if s.count(o) != 1:
            print(mid, "NOT APPLIED (text found %d times)" % s.count(o), what); return
        s = s.replace(o, n)
    p.write_bytes(s.replace("\n", nl).encode("utf-8"))
    try:
        r = subprocess.run([sys.executable, "-B", "-m", "pytest", "-q", "-p", "no:cacheprovider", f"tests/{test}.py"],
                           cwd=d, capture_output=True, text=True, timeout=120)
        failed = sorted(set(re.findall(r"^FAILED \S+::(\w+)", r.stdout, re.M)))
        res = "caught" if r.returncode else "SURVIVED"
        print(mid, res, "|", what, "|", test, "|", ", ".join(failed)[:160], flush=True)
    except subprocess.TimeoutExpired:
        print(mid, "caught (test run hung)", "|", what, "|", test, flush=True)
    shutil.rmtree(d.parent, ignore_errors=True)


only = sys.argv[1:]
for m in M:
    if not only or m[0] in only:
        run(*m)
