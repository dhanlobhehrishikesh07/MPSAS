"""Checks the countable claims in CHANGELOG.md, MODULARIZATION.md, DOCS_BY_VERSION.md and DOCUMENT_REGISTER.md.
Run from the repository root (needs the full history and tags)."""
import ast, collections, pathlib, re, subprocess

def git(*a):
    return subprocess.run(["git", *a], capture_output=True, text=True, encoding="utf-8").stdout.strip()
def text(p):
    return pathlib.Path(p).read_text(encoding="utf-8-sig")

mods = {p.stem for p in pathlib.Path("sync_engine").glob("*.py")} - {"__init__"}
rows = {}
for line in text("MODULARIZATION.md").splitlines():
    m = re.match(r"\| `(\w+)\.py` \|.*\|([^|]*)\|\s*$", line)
    if m:
        rows[m[1]] = set() if m[2].strip() == "none" else {x.strip() for x in m[2].split(",")}
print("modules", len(mods), "| without row", sorted(mods - set(rows)), "| row without module", sorted(set(rows) - mods))
diff = []
for name, doc in sorted(rows.items()):
    got = set()
    for n in ast.walk(ast.parse(text(f"sync_engine/{name}.py"))):
        if isinstance(n, ast.ImportFrom):
            base = (n.module or "").split(".")
            if n.level == 1 or base[0] == "sync_engine":
                rest = base[1:] if base[0] == "sync_engine" else [b for b in base if b]
                got |= {rest[0]} if rest else {a.name for a in n.names}
        elif isinstance(n, ast.Import):
            got |= {a.name.split(".")[1] for a in n.names if a.name.startswith("sync_engine.")}
    if got & mods != doc:
        diff.append((name, sorted(doc), sorted(got & mods)))
print("import table mismatches", diff)

tags = [f"v{i:02d}" for i in range(1, 73)]
entries = re.findall(r"^- (\S+ \S+) (v\d\d) \(.*?: (.*)$", text("CHANGELOG.md"), re.M)
bad = []
for when, v, subject in entries:
    ref = v + "^{commit}"
    if git("log", "-1", "--format=%ad", "--date=format:%Y-%m-%d %H:%M", ref) != when:
        bad.append((v, "date"))
    if not git("log", "-1", "--format=%s", ref).startswith(subject[:25]):
        bad.append((v, "subject"))
    if "update " in subject:
        names = {f.split("/")[-1] for f in git("log", "-1", "--format=", "--name-only", ref).split()}
        bad += [(v, f) for f in subject.split("update ", 1)[1].split(", ") if f not in names]
print("changelog version entries", len(entries), "| mismatches", bad)

times = {t: int(git("log", "-1", "--format=%at", t + "^{commit}")) for t in tags}
found = re.findall(r"^\| (\S+) \| \[(v\d\d)\].*?\| \[([^\]]+)\]\([^)]+\) \| \[open\]\(\S+/blob/(\w+)/(\S+)\) \|$",
                   text("docs/DOCS_BY_VERSION.md"), re.M)
bad = []
for day, at, name, commit, path in found:
    if subprocess.run(["git", "cat-file", "-e", f"{commit}:{path}"], capture_output=True).returncode:
        bad.append((name, commit[:7], "file not in commit"))
        continue
    saved = int(git("log", "-1", "--format=%at", commit))
    if [t for t in tags if times[t] <= saved][-1] != at or not git("log", "-1", "--format=%ai", commit).startswith(day):
        bad.append((name, commit[:7], "version or date"))
print("document revisions", len(found), "| mismatches", bad)

notes = sorted(pathlib.Path("docs/versions").glob("v[0-9]*.md"))
extra = [p.stem for p in notes if "## 📎 Related documents" in p.read_text(encoding="utf-8")]
print("version notes", len(notes), "| with a Related documents section", len(extra))
diagram = text("docs/diagrams/visual-master/visual-master.mmd")
print("engine modules absent from visual-master.mmd", sorted(m for m in mods if m + ".py" not in diagram))
