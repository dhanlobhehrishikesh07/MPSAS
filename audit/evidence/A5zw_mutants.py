"""C8: does each test fail when the behaviour it protects is broken?
Each mutant is one change to a temporary copy of the code; the related test file is run on it.
Run from the repository root:
    xvfb-run -a python audit/evidence/A5zw_mutants.py [ids]
Needs pytest, tkinter, watchdog, psutil, firebase_admin, google-api-python-client,
google-auth-oauthlib. Level: simulated (Linux)."""
import re, shutil, subprocess, sys, tempfile
from pathlib import Path

ROOT = Path.cwd()
CAL, CAT, CON, CRA, LIFE, FLT, G2, G6, GUI, SMK = (
    "test_calibration_section5c_ii", "test_catch_up", "test_concurrency_fix", "test_crash_recovery_process",
    "test_engine_lifecycle", "test_fleet_section3", "test_gate_section2", "test_gate_section6a",
    "test_gui_stop_controller", "test_gui_stop_smoke")
TM, CU, TH, FC, GA = ("sync_engine/throttle_monitor.py", "sync_engine/catch_up.py", "threads.py",
                      "sync_engine/fleet_client.py", "sync_engine/gate.py")
M = [  # id, behaviour broken, file, old, new, test file
 ("N01", "less careful large baseline used (max, not min)", TM, "return min(candidates) if candidates else None", "return max(candidates) if candidates else None", CAL),
 ("N02", "MB/s breach triggers on the first low tick", TM, "triggered = breach_counter >= SUSTAINED_BREACH_TICKS\n    if triggered:\n        log.warning(f'[FleetMonitor] sustained MB/s", "triggered = breach_counter >= 1\n    if triggered:\n        log.warning(f'[FleetMonitor] sustained MB/s", CAL),
 ("N03", "old empty folder published too", CU, "if cutoff is not None and _stamp(p) < cutoff - SLACK_S:\n                        continue", "if False:\n                        continue", CAT),
 ("N04", "stop ignored once the walk has begun", CU, "            if stop_event.is_set():\n                return summary\n", "", CAT),
 ("N05", "recovery adopts a different-size file", CU, "same = p.stat().st_size == int(meta.get(\"size_bytes\", -1))", "same = True", CAT),
 ("N06", "folder find-or-create not locked", "sync_engine/indexed_store.py", "        with self._lock:\n            existing_uid = self._index.get(lookup_key)", "        if True:\n            __import__(\"time\").sleep(0.01)\n            existing_uid = self._index.get(lookup_key)\n            __import__(\"time\").sleep(0.01)", CON),
 ("N07", "recovery mode ignored by the scan", CU, "if recovery and scan_files:", "if False:", CRA),
 ("N08", "resume runs on the start thread", TH, "                t_resume.start()\n", "                self._run_resume()\n                t_resume.start = lambda: None\n", LIFE),
 ("N09", "scan runs although a stop came during replay", TH, "        if self._stop.is_set():\n            self._set_scan(proj_name, \"incomplete\")\n            return\n", "", LIFE),
 ("N10", "settings written in place, not atomically", "sync_engine/engine_settings.py", "    tmp = SETTINGS_PATH.with_name(SETTINGS_PATH.name + \".tmp\")\n    tmp.write_text(json.dumps(data, indent=2), encoding=\"utf-8\")\n    os.replace(tmp, SETTINGS_PATH)", "    SETTINGS_PATH.write_text(json.dumps(data, indent=2), encoding=\"utf-8\")", LIFE),
 ("N11", "restart can be interleaved", TH, "        with self._lifecycle_lock:\n            name = server_name or self.server_name", "        if True:\n            name = server_name or self.server_name", LIFE),
 ("N12", "resume jitter removed", FC, "return base_tick_interval * (1 + random.uniform(0, jitter_max_pct))", "return base_tick_interval", FLT),
 ("N13", "lease taken without a transaction", FC, "new_val = _fb_transaction(f\"Fleet/{project}/quota_tokens\", _update_fn)\n\n    if new_val is None:\n        # Transaction failed", "new_val = _update_fn(_fb_get(f\"Fleet/{project}/quota_tokens\"))\n    _fb_set(f\"Fleet/{project}/quota_tokens\", new_val)\n\n    if new_val is None:\n        # Transaction failed", FLT),
 ("N14", "lease zeroed without a transaction", FC, "_fb_transaction(f\"Fleet/{project}/leases/{device}\", _zero_fn)", "_fb_set(f\"Fleet/{project}/leases/{device}\", _zero_fn(_fb_get(f\"Fleet/{project}/leases/{device}\")))", FLT),
 ("N15", "refill not capped", FC, "return min(quota_tokens_max, pool + refill_amount)", "return pool + refill_amount", FLT),
 ("N16", "gate judges a window that is not full", GA, "if len(self.window) < self.window.maxlen:", "if not self.window:", G2),
 ("N17", "gate uses the median, not p95", GA, "p95 = _percentile([lat for _, lat in self.window], 95)", "p95 = _percentile([lat for _, lat in self.window], 50)", G2),
 ("N18", "sparse estimate stays frozen at the seed", GA, "    def current_p95_latency_seconds(self)", "    def current_p95_latency_seconds(self):\n        if self.bootstrap_p95_latency_seconds is not None and len(self.window) < self.window.maxlen:\n            return self.bootstrap_p95_latency_seconds\n        return self._real_p95()\n\n    def _real_p95(self)", G6),
 ("N19", "window exits while the stop is still running", "gui_stop_controller.py", "return self._close_requested and not self.closing", "return self._close_requested", GUI),
 ("N20", "Stop runs on the window thread", "gui_stop_controller.py", "    def begin_close(self):", "    def begin_close(self):\n        if self.tm.state == RUNNING:\n            self.tm.full_stop()", SMK),
]


def run(mid, what, rel, old, new, test):
    d = Path(tempfile.mkdtemp()) / "r"
    shutil.copytree(ROOT, d, ignore=shutil.ignore_patterns(".git", "audit", "__pycache__", "logs", "Server"))
    p = d / rel
    s = p.read_bytes().decode("utf-8")
    nl = "\r\n" if "\r\n" in s else "\n"
    s = s.replace("\r\n", "\n")
    if s.count(old) != 1:
        print(mid, "NOT APPLIED (text found %d times)" % s.count(old), what)
        return
    p.write_bytes(s.replace(old, new).replace("\n", nl).encode("utf-8"))
    args = [f"tests/{test}.py"] if test == CON else ["-m", "pytest", "-q", "-p", "no:cacheprovider", f"tests/{test}.py"]
    try:
        r = subprocess.run([sys.executable, "-B", *args], cwd=d, capture_output=True, text=True, timeout=180)
        failed = sorted(set(re.findall(r"^FAILED \S+::(\w+)", r.stdout, re.M)))
        res = "caught" if r.returncode else "SURVIVED"
        print(mid, res, "|", what, "|", test, "|", ", ".join(failed)[:200], flush=True)
    except subprocess.TimeoutExpired:
        print(mid, "caught (test run hung)", "|", what, "|", test, flush=True)
    shutil.rmtree(d.parent, ignore_errors=True)


only = sys.argv[1:]
for m in M:
    if not only or m[0] in only:
        run(*m)
