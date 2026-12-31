"""A5 part 15: break one behaviour in a temporary copy and see which tests notice.
Run from the repository root: python audit/evidence/A5o_checks.py <mutant number> <all|name part ...>"""
import pathlib, shutil, subprocess, sys, tempfile

ROOT = pathlib.Path.cwd()
TM = "sync_engine/throttle_monitor.py"
MUTANTS = [
    ("none (control)", None),
    ("small pool share cap removed", (TM, "        gate4 = min(gate4, small_share_ceiling)\n", "        pass\n")),
    ("large pool share may take the whole ceiling", (TM,
        "large_share_ceiling = max(1, int(admission_ceiling * LARGE_PAYLOAD_POOL_RESERVE_PCT))",
        "large_share_ceiling = max(1, int(admission_ceiling))")),
    ("upload never publishes its bundle", ("sync_engine/sync_ops.py",
        '_fb_ref("/").update(atomic_bundle)', "pass")),
]
name, m = MUTANTS[int(sys.argv[1])]
files = sorted(p.relative_to(ROOT).as_posix() for p in (ROOT / "tests").glob("test_*.py")
               if p.name != "test_gui_stop_smoke.py" and (sys.argv[2] == "all" or any(k in p.name for k in sys.argv[2:])))
tmp = pathlib.Path(tempfile.mkdtemp()) / "r"
shutil.copytree(ROOT, tmp, ignore=shutil.ignore_patterns(".git", "audit", "__pycache__", "Server", "logs"))
if m:
    f = tmp / m[0]
    text = f.read_text(encoding="utf-8")
    assert text.count(m[1]) == 1, (name, text.count(m[1]))
    f.write_text(text.replace(m[1], m[2]), encoding="utf-8")
r = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "--tb=no", *files],
                   cwd=tmp, capture_output=True, text=True, timeout=280)
lines = r.stdout.strip().splitlines()
print(f"--- {name}, {len(files)} files (exit {r.returncode})")
print("\n".join(l for l in lines if l.startswith(("FAILED", "ERROR"))))
print(lines[-1] if lines else r.stderr[-800:])
shutil.rmtree(tmp.parent)
