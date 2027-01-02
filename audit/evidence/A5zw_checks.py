"""C8 reproductions. Run from the repository root:  python audit/evidence/A5zw_checks.py
Works on temporary copies. Dummy files only. Level: simulated (Linux)."""
import importlib, shutil, subprocess, sys, tempfile
from pathlib import Path

ROOT = Path.cwd()
IGNORE = shutil.ignore_patterns(".git", "audit", "__pycache__", "logs", "Server")


def copy():
    d = Path(tempfile.mkdtemp()) / "r"
    shutil.copytree(ROOT, d, ignore=IGNORE)
    return d


def race(d):
    return subprocess.run([sys.executable, "-B", "tests/test_concurrency_fix.py"], cwd=d,
                          capture_output=True, text=True, timeout=60).returncode


def break_lock(d):
    p = d / "sync_engine/indexed_store.py"
    s = p.read_text(encoding="utf-8")
    old = "        with self._lock:\n            existing_uid = self._index.get(lookup_key)"
    assert s.count(old) == 1
    p.write_text(s.replace(old, '        if True:\n            existing_uid = self._index.get(lookup_key)\n'
                                '            __import__("time").sleep(0.01)'), encoding="utf-8")


# 1. the race test: where it writes, and whether leftovers blind it
d = copy(); break_lock(d)
print("RACE broken lock, no leftovers: exit", race(d))
shutil.rmtree(d.parent)
d = copy()
print("RACE unchanged code: exit", race(d), "| left in the project:",
      sorted(p.relative_to(d).as_posix() for p in (d / "Server").rglob("*.json")))
break_lock(d)
print("RACE broken lock, after one good run: exit", race(d))
shutil.rmtree(d.parent)

# 2. the crash test's code copy and credential files
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]
sys.dont_write_bytecode = True
d = copy()
names = ["serviceAccountKey.json", "client_secrets.json", "token.json"]
for n in names:
    (d / n).write_text("dummy", encoding="utf-8")
crash = importlib.import_module("test_crash_recovery_process")
crash.CODE = d
out = crash._copy_code(Path(tempfile.mkdtemp()) / "code")
print("COPY credential files in the temp copy:", [n for n in names if (out / n).exists()])
shutil.rmtree(d.parent); shutil.rmtree(out.parent)

# 3. the fleet test never restores what it replaces
import sync_engine.fleet_client as fc
before = {k: v for k, v in vars(fc).items() if callable(v)}
t = importlib.import_module("test_fleet_section3")
for f in t.TESTS:
    f()
print("LEAK fleet_client names still replaced:", sorted(k for k, v in before.items() if vars(fc)[k] is not v))

# 4. catch-up: the "old empty folder" check passes only because the folder is already tracked
d = copy()
p = d / "sync_engine/catch_up.py"
s = p.read_text(encoding="utf-8").replace("\r\n", "\n")
old = "if cutoff is not None and _stamp(p) < cutoff - SLACK_S:\n                        continue"
assert s.count(old) == 1
p.write_text(s.replace(old, "if False:\n                        continue"), encoding="utf-8")
r = subprocess.run([sys.executable, "-B", "-m", "pytest", "-q", "-p", "no:cacheprovider", "tests/test_catch_up.py",
                    "-k", "empty_new_folder"], cwd=d, capture_output=True, text=True, timeout=90)
print("OLDDIR age check removed, the test named for it: exit", r.returncode)
shutil.rmtree(d.parent)

# 5. two threads print through the child's say(): lines can merge
d = Path(tempfile.mkdtemp())
(d / "s.py").write_text(
    "import sys, threading\n"
    "def say(*a): print('@@' + ' '.join(str(x) for x in a), flush=True)\n"
    "ts=[threading.Thread(target=lambda i=i: [say('T', i) for _ in range(20000)]) for i in range(2)]\n"
    "[t.start() for t in ts]; [t.join() for t in ts]\n", encoding="utf-8")
lines = subprocess.run([sys.executable, "-u", str(d / "s.py")], capture_output=True, text=True).stdout.splitlines()
print("PRINT merged lines out of 40000:", sum(1 for x in lines if x.count("@@") > 1))
shutil.rmtree(d)
