"""A5 part 30: archive README claims, static checks of the diagram sources, secret patterns, and the number of
distinct lines in the master snapshots. Run from the repository root: python audit/evidence/A5ze_checks.py
(level: reading, by script; diagrams are not rendered)"""
import collections, glob, hashlib, re, subprocess, urllib.parse
from pathlib import Path
D = Path("docs/archive/local-copy-2026-12-28")
def lines(p): return Path(p).read_text(encoding="utf-8").replace("\r", "").split("\n")

print("[1] README table")
rows = [l for l in lines(D / "README.md") if re.match(r"\| (\d{4}-|not in name)", l)]
status = collections.Counter(); bad_hash = []; bad_link = []; links = 0
for l in rows:
    c = [x.strip() for x in l.strip().strip("|").split(" | ")]
    want = c[-1].strip("` |"); status[c[2]] += 1
    rel = urllib.parse.unquote(c[1].split("](", 1)[1][:-1])
    if hashlib.sha256((D / rel).read_bytes()).hexdigest()[:12] != want: bad_hash.append(rel)
    m = re.search(r"blob/docs-phase1-start/([^)]+)\)|\]\(\.\./\.\./\.\./([^)]+)\)", l)
    if m:
        links += 1
        spec = ("docs-phase1-start:" + m[1]) if m[1] else ("HEAD:" + m[2])
        r = subprocess.run(["git", "show", urllib.parse.unquote(spec)], capture_output=True)
        if r.returncode or hashlib.sha256(r.stdout).hexdigest()[:12] != want: bad_link.append(spec)
print("    rows", len(rows), dict(status), "| hash mismatches", len(bad_hash))
print("    'same file elsewhere' links", links, "| not the same bytes", len(bad_link))
for b in bad_link: print("      ", b)

print("[2] diagram sources")
for f in sorted(glob.glob(str(D / "Mermaid" / "*.mmd"))):
    stack = []; node = {}; edges = []; mixed = []; ids = set()
    for i, l in enumerate(lines(f), 1):
        s = l.strip()
        if s.startswith(("%%", "flowchart", "classDef", "class ")): continue
        m = re.match(r"subgraph (\w+)", s)
        if m: stack.append(m[1]); ids.add(m[1]); continue
        if s == "end": stack and stack.pop(); continue
        core = re.sub(r'"[^"]*"', '""', s)
        if re.search(r'--\s*""\s*-\.->|-\.\s*""\s*-->', core): mixed.append(i)
        for d in re.findall(r'\b(\w+)(?=\(\[|\[\[|\[")', core): node.setdefault(d, stack[-1] if stack else None)
        if re.search(r"-->|\.->|---", core):
            t = re.sub(r'\(\[""\]\)|\[\[""\]\]|\[""\]', "", core)
            t = re.sub(r'(--|-\.)\s*""\s*(\.->|-->|---)', "-->", t).replace("-.->", "-->").replace("---", "-->")
            p = [x.strip() for x in t.split("-->")]; edges += list(zip(p, p[1:]))
    cl = {(node.get(a), node.get(b)) for a, b in edges}
    two = {tuple(sorted(x)) for x in cl if x[0] and x[1] and x[0] != x[1] and (x[1], x[0]) in cl}
    print("   ", Path(f).name[:52], "| nodes", len(node), "edges", len(edges), "| mixed-arrow lines", mixed,
          "| two-way subgraph pairs", len(two))

print("[3] secret patterns in the files read today")
pats = {"private-key": "BEGIN [A-Z ]*PRIVATE KEY", "google-api-key": r"AIza[0-9A-Za-z_\-]{30}",
        "github-token": "gh[pousr]_[0-9A-Za-z]{30}", "email": r"[\w.+-]+@[\w-]+\.[a-z]{2,}", "user-path": r"[A-Z]:\\+Users\\"}
files = [p for p in D.rglob("*") if p.suffix in (".md", ".csv", ".mmd") or p.name == ".gitattributes"]
print("    files", len(files), {n: sum(bool(re.search(x, p.read_text(encoding="utf-8"))) for p in files) for n, x in pats.items()})

print("[4] distinct lines in the master snapshots, oldest first (after the batch files and the combined file)")
seen = set()
for f in glob.glob(str(D / "Mermaid" / "VB-A*.mmd")) + glob.glob(str(D / "Mermaid" / "*FIXED_v2_2026*.mmd")): seen |= set(lines(f))
total = 0
for f in sorted(glob.glob(str(D / "Mermaid" / "2026-*.mmd"))):
    new = [l for l in lines(f) if l not in seen]; seen |= set(new); total += sum(map(len, new))
    print("   ", Path(f).name[:19], "lines", len(lines(f)), "new", len(new))
print("    new characters", total)
