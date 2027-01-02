"""C8: for mutants whose own test file missed them and whose whole-folder run aborted or was not
done, run every test file (not the GUI smoke test) in its own process. BASE = unchanged code.
Run from the repository root:
    xvfb-run -a python audit/evidence/A5zw_perfile.py BASE N10 ...
Level: simulated (Linux)."""
import re, shutil, subprocess, sys, tempfile
from pathlib import Path
sys.argv, ids = sys.argv[:1] + ["none"], sys.argv[1:]
exec(Path("audit/evidence/A5zw_mutants.py").read_text(encoding="utf-8"))
for mid, what, rel, old, new, _ in [("BASE", "unchanged code", None, None, None, None)] + M:
    if mid not in ids:
        continue
    d = Path(tempfile.mkdtemp()) / "r"
    shutil.copytree(ROOT, d, ignore=shutil.ignore_patterns(".git", "audit", "__pycache__", "logs", "Server"))
    if rel:
        p = d / rel
        s = p.read_bytes().decode("utf-8").replace("\r\n", "\n")
        assert s.count(old) == 1, mid
        p.write_bytes(s.replace(old, new).encode("utf-8"))
    bad, files = [], sorted(f for f in (d / "tests").glob("test_*.py") if f.name != "test_gui_stop_smoke.py")
    for f in files:
        try:
            r = subprocess.run([sys.executable, "-B", "-m", "pytest", "-q", "-p", "no:cacheprovider",
                                f"tests/{f.name}"], cwd=d, capture_output=True, text=True, timeout=150)
            if r.returncode not in (0, 5):          # 5 = no tests collected
                names = sorted(set(re.findall(r"^FAILED \S+?::(\S+)", r.stdout, re.M)))
                bad.append(f"{f.name}[{r.returncode}]:{','.join(names)}")
        except subprocess.TimeoutExpired:
            bad.append(f"{f.name}[timeout]")
    print(mid, "|", what, "| files", len(files), "| not passing:", " ".join(bad) or "none", flush=True)
    shutil.rmtree(d.parent, ignore_errors=True)
