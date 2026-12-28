"""Fails when the documents and the register disagree, or a local link is broken."""
import glob, os, re, sys, urllib.parse

os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
REG = "docs/governance/DOCUMENT_REGISTER.md"
STATUS = {"Current", "Partly old", "History", "Not checked"}
errors, listed, ids, seen = [], set(), set(), {}

for line in open(REG, encoding="utf-8"):
    m = re.match(r"\| (DOC-\d+) \| \[([^\]]+)\]\([^)]+\) \|[^|]*\| ([^|]+) \|", line)
    if not m:
        continue
    doc_id, path, status = m.group(1), m.group(2), m.group(3).strip()
    if doc_id in ids:
        errors.append("duplicate ID " + doc_id)
    ids.add(doc_id)
    listed.add(path)
    if status not in STATUS:
        errors.append("bad status: " + path)
    if not os.path.isfile(path):
        errors.append("listed but missing: " + path)

found = glob.glob("*.md") + glob.glob("docs/**/*", recursive=True)
for f in found:
    f = f.replace(os.sep, "/")
    if os.path.isfile(f) and not f.startswith(("docs/archive/", "docs/versions/v")) and f not in listed:
        errors.append("not in register: " + f)
    if f.endswith(".md") and not f.startswith("docs/archive/"):
        for link in re.findall(r"\]\(([^)#\s]+)", open(f, encoding="utf-8").read()):
            if not link.startswith(("http", "mailto")):
                target = os.path.join(os.path.dirname(f), urllib.parse.unquote(link))
                if not os.path.exists(target):
                    errors.append("broken link in %s: %s" % (f, link))

for f in found:
    f = f.replace(os.sep, "/")
    if not os.path.isfile(f) or f.startswith("docs/archive/"):
        continue
    if f.endswith(".docx") and os.path.isfile(f[:-5] + ".md"):
        errors.append("second copy of a .md document: " + f)
    if f.startswith(("docs/current/", "docs/governance/")) and f.endswith(".md") and not f.endswith("TEMPLATE.md"):
        if not open(f, encoding="utf-8").readline().startswith("> **Status:**"):
            errors.append("no status line: " + f)
    with open(f, "rb") as fh:
        data = fh.read()
    if data in seen:
        errors.append("identical files: %s and %s" % (seen[data], f))
    seen[data] = f

# Warning only: every engine module should be named in the module design.
design = open("MODULARIZATION.md", encoding="utf-8").read()
for f in sorted(glob.glob("sync_engine/*.py")):
    name = os.path.basename(f)
    if name != "__init__.py" and "| `%s` |" % name not in design:
        print("::warning file=%s::%s has no row in MODULARIZATION.md" % (f.replace(os.sep, "/"), name))

# Warning only: very long paths break cloning on Windows.
for f in glob.glob("**/*", recursive=True):
    if len(f) > 160 and os.path.isfile(f):
        print("::warning::path too long for Windows (%d characters): %s" % (len(f), f.replace(os.sep, "/")))

print("\n".join(errors) or "Documentation check passed (%d documents)." % len(listed))
sys.exit(1 if errors else 0)
