"""A5 part 28: check docs/versions and the modularization record against the git tags (independent of the notes).
Run from the repository root: python audit/evidence/A5zc_versions.py   (level: reading / static comparison)"""
import ast, pathlib, re, subprocess
def g(*a): return subprocess.run(["git", *a], capture_output=True, text=True).stdout
print("tags:", len(g("tag").split()), "extra:", [t for t in g("tag").split() if not re.fullmatch(r"v\d\d", t)])
EMPTY = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"; ok = 0; diff = []
for i in range(1, 73):
    t = f"v{i:02d}"; p = f"v{i-1:02d}" if i > 1 else EMPTY
    if i == 20: p = "v18"                      # the note says it compares with v18
    row = next(l for l in pathlib.Path(f"docs/versions/{t}.md").read_text().splitlines() if re.match(r"\| \d\d \w{3} 2026 \|", l))
    c = [x.strip() for x in row.split("|")[1:-1]]
    ns = [l.split("\t") for l in g("diff", "--numstat", "--no-renames", "--ignore-space-at-eol", p, t, "--", "*.py").splitlines()]
    got = (sum(int(x[0]) for x in ns), sum(int(x[1]) for x in ns), g("log", "-1", "--format=%ad", "--date=format:%d %b %Y", t).strip())
    a = re.search(r"\+(\d+)", c[3]); d = re.search(r"−(\d+)", c[3])
    bad = (a and int(a[1]) != got[0]) or (d and int(d[1]) != got[1]) or c[0] != got[2]
    (diff.append((t, c[0], c[3], got)) if bad else None); ok += not bad
print(f"size and date rows that match git (end-of-line spaces ignored): {ok} of 72; differ: {diff}")
def defs(ref, paths):
    out = {}
    for f in paths:
        for n in ast.walk(ast.parse(g("show", f"{ref}:{f}") or "")):
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
                b = n.body[1:] if ast.get_docstring(n) else n.body
                out[n.name] = ast.dump(ast.Module(body=b, type_ignores=[])) + ast.dump(n.args)
    return out
def py(ref, pre=""): return [f for f in g("ls-tree", "-r", "--name-only", ref).split() if f.endswith(".py") and f.startswith(pre)]
new = defs("v14", py("v14", "sync_engine/"))
for old in ("v11", "v13"):
    o = defs(old, ["core.py"])
    print(f"v14 package vs {old} core.py: changed={sorted(k for k in o if k in new and o[k] != new[k])} missing={sorted(set(o) - set(new))}")
for a, b, pre in (("v43", "v45", ""), ("v54", "v59", "sync_engine/")):
    files = sorted(set(py(a, pre)) | set(py(b, pre))); files = [f for f in files if not f.startswith(("testbench/", "tests/"))]
    def dump(r, f):
        t = ast.parse(g("show", f"{r}:{f}") or "")
        for n in ast.walk(t):
            if isinstance(n, (ast.Module, ast.FunctionDef, ast.ClassDef)) and ast.get_docstring(n) is not None: n.body = n.body[1:]
        return ast.dump(t)
    print(f"{a} vs {b} code structure differs in: {[f for f in files if dump(a, f) != dump(b, f)]}")
src = g("show", "v13:core.py")
n = [x for x in ast.walk(ast.parse(src)) if isinstance(x, (ast.FunctionDef, ast.ClassDef))]
print("v11 core.py lines:", g("show", "v11:core.py").count("\n"), "| v13 core.py lines:", src.count("\n"),
      "| definitions v11:", sum(isinstance(x, (ast.FunctionDef, ast.ClassDef)) for x in ast.walk(ast.parse(g("show", "v11:core.py")))))
