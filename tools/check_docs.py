"""Fails when the documents and the register disagree, or a local link is broken."""
import glob, os, re, sys, urllib.parse

os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
REG = "docs/DOCUMENT_REGISTER.md"
STATUS = {"Current", "Partly old", "History", "Not checked"}
errors, listed, ids = [], set(), set()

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

print("\n".join(errors) or "Documentation check passed (%d documents)." % len(listed))
sys.exit(1 if errors else 0)
