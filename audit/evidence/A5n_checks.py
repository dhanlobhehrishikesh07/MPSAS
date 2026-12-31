"""A5 part 14: break one behaviour in a temporary copy and see which tests notice.
Run from the repository root: python audit/evidence/A5n_checks.py"""
import pathlib, shutil, subprocess, sys, tempfile

ROOT = pathlib.Path.cwd()
FILES = sorted(p.relative_to(ROOT).as_posix() for p in (ROOT / "tests").glob("test_*.py")
               if any(k in p.name for k in ("gate", "throttle", "calibration", "fleet", "worker_pool")))
MUTANTS = {
    "none (control)": None,
    "two failures no longer lower the limit": ("sync_engine/gate.py",
        "if failures >= 2 or p95 > self.latency_threshold_ms:", "if p95 > self.latency_threshold_ms:"),
    "no hold during cooldown": ("sync_engine/gate.py",
        "if self._cooldown_remaining > 0:", "if False:"),
    "monitor never fires the bandwidth probe": ("sync_engine/throttle_monitor.py",
        "                _fire_bandwidth_probe()\n", "                pass\n"),
    "a decrease no longer changes the limit": ("sync_engine/gate.py",
        "self.current_limit = max(self.floor, self.current_limit * self.decrease_factor)", "pass"),
}
# the two changes that the files above miss, run again against every test file but the GUI smoke test
ALL = sorted(p.relative_to(ROOT).as_posix() for p in (ROOT / "tests").glob("test_*.py")
             if p.name != "test_gui_stop_smoke.py")
WIDE = ["none (control)", "no hold during cooldown", "monitor never fires the bandwidth probe"]
for name, files in [(n, FILES) for n in MUTANTS] + [(n, ALL) for n in WIDE]:
    m = MUTANTS[name]
    tmp = pathlib.Path(tempfile.mkdtemp()) / "r"
    shutil.copytree(ROOT, tmp, ignore=shutil.ignore_patterns(".git", "audit", "__pycache__"))
    if m:
        f = tmp / m[0]
        text = f.read_text(encoding="utf-8")
        assert text.count(m[1]) == 1, (name, text.count(m[1]))
        f.write_text(text.replace(m[1], m[2]), encoding="utf-8")
    r = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "--tb=no", *files],
                       cwd=tmp, capture_output=True, text=True, timeout=250)
    lines = r.stdout.strip().splitlines()
    print(f"--- {name}, {len(files)} files (exit {r.returncode})")
    print("\n".join(l for l in lines if l.startswith(("FAILED", "ERROR"))))
    print(lines[-1] if lines else r.stderr[-800:])
    shutil.rmtree(tmp.parent)
