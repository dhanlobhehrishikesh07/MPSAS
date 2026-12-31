"""A5 part 13: causes of test failures. Run from a COPY of the repository: python audit/evidence/A5m_checks.py
Needs pytest, tkinter, xvfb and the project's libraries. Nothing in tests/ is changed: variants are temporary files."""
import pathlib, subprocess, sys
def run(args, x=False):
    cmd = ["xvfb-run", "-a"] if x else []
    r = subprocess.run(cmd + [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-p", "no:logging", *args],
                       capture_output=True, text=True, errors="replace", timeout=250)
    out = r.stdout + r.stderr
    last = [l for l in r.stdout.splitlines() if " passed" in l or " failed" in l]
    return r.returncode, ("Fatal Python error: Aborted" in out), (last[-1] if last else "no summary")

print("--- F-002: force the folder delete to beat the first chunk's write")
t = pathlib.Path("tests/test_apply_ops_section6c.py"); src = t.read_text(encoding="utf-8")
slow = src.replace("        idx = int(gid[1:])\n        if idx == 1 and",
                   "        idx = int(gid[1:])\n        if idx == 0: time.sleep(0.3)\n        if idx == 1 and")
assert slow != src
v = pathlib.Path("tests/test_zz_variant.py"); v.write_text(slow, encoding="utf-8")
for i in range(3): print("chunk 0 delayed:", run([str(v), "-k", "reference_hardware"])[2])
v.unlink()

print("--- F-001: clear completion history before each test")
files = sorted(str(p) for p in pathlib.Path("tests").glob("test_*.py") if "gui_stop_smoke" not in p.name)
split = [f for f in files if "pool_split" in f]
before = [f for f in files if f < split[0]]
print("files before it, then pool_split:", run(before + split)[2])
c = pathlib.Path("tests/conftest.py"); keep = c.read_text(encoding="utf-8")
c.write_text(keep + "\nimport pytest\n@pytest.fixture(autouse=True)\ndef _a5m_clear():\n"
             "    from sync_engine import state\n    state._file_completions.clear(); state._bytes_completions.clear()\n", encoding="utf-8")
print("same, history cleared:       ", run(before + split)[2])
c.write_text(keep, encoding="utf-8")

print("--- abort: GUI smoke test followed by the pool resize test")
for label, a in (("both", ["tests/test_gui_stop_smoke.py", "tests/test_pool_resize_real_concurrency.py"]),
                 ("resize only", ["tests/test_pool_resize_real_concurrency.py"])):
    for i in range(3):
        rc, fatal, last = run(a, x=True); print(f"{label}: exit {rc} | interpreter abort: {fatal} | {last}")

print("--- section4b with the gate and the lease deliberately broken")
g = pathlib.Path("sync_engine/gate.py"); f = pathlib.Path("sync_engine/fleet_client.py")
keep = (g.read_text(encoding="utf-8"), f.read_text(encoding="utf-8"))
g.write_text(keep[0] + "\nGate.evaluate = lambda self: 0\n", encoding="utf-8")
f.write_text(keep[1] + "\ntry_lease = lambda project, requested: 10**9\nis_global_cooldown_active = lambda project: None\n", encoding="utf-8")
log = pathlib.Path("logs"); 
r = subprocess.run([sys.executable, "-m", "pytest", "-q", "-s", "-p", "no:cacheprovider", "-p", "no:logging",
                    "tests/test_throttle_monitor_section4b.py"], capture_output=True, text=True, errors="replace", timeout=100)
g.write_text(keep[0], encoding="utf-8"); f.write_text(keep[1], encoding="utf-8")
own = [l[l.find(k):].split(" \u2014 {")[0] for l in r.stdout.splitlines() for k in ("PASS ", "FAIL ") if k in l]
print("\n".join(own)); print(r.stdout.strip().splitlines()[-1])
