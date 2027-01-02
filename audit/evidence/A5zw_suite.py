"""C8: for each mutant its own test file missed, run the whole tests/ folder (without the GUI
smoke test, which can abort a full run: F-103) and list failures that the unchanged code does not have.
Run from the repository root, ids as arguments, BASE for unchanged code:
    xvfb-run -a python audit/evidence/A5zw_suite.py BASE N01 ...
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
    try:
        r = subprocess.run([sys.executable, "-B", "-m", "pytest", "tests", "-q", "-p", "no:cacheprovider",
                            "--ignore=tests/test_gui_stop_smoke.py"], cwd=d, capture_output=True, text=True, timeout=280)
        failed = sorted(set(re.findall(r"^FAILED (\S+)", r.stdout, re.M)))
        tail = r.stdout.strip().splitlines()[-1] if r.stdout.strip() else "no output"
        if r.returncode < 0:
            print(mid, "aborted:", " / ".join(l.strip() for l in r.stderr.splitlines() if "Fatal" in l or "Tcl" in l or 'File "' in l)[:900])
        print(mid, "|", what, "| exit", r.returncode, "|", tail, "|", " ".join(failed), flush=True)
    except subprocess.TimeoutExpired:
        print(mid, "|", what, "| run timed out", flush=True)
    shutil.rmtree(d.parent, ignore_errors=True)
