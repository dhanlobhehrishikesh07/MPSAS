"""A5 part 31: function-batch wrappers against their .mmd sources; visual-master parts against the full source.
Run from the repository root: python audit/evidence/A5zf_checks.py (level: reading, by script; nothing is rendered)"""
import glob, re
from pathlib import Path

def read(p): return Path(p).read_text(encoding="utf-8").replace("\r", "")
def blocks(t): return re.findall(r"```mermaid\n(.*?)```", t, re.S)
ARROW = re.compile(r"-->|\.->|---|==>")

print("[1] wrappers")
for n in ("a1", "a2", "a4", "a1-a4-combined"):
    d = "docs/diagrams/function-batches/" + n
    b = blocks(read(d + ".md"))
    print("   ", n, "| one block, same as .mmd:", len(b) == 1 and b[0].rstrip() == read(d + ".mmd").rstrip())

def parse(text):
    stack, boxes, groups, arrows = [], {}, {}, []
    for raw in text.split("\n"):
        s = raw.strip()
        if s.startswith(("%%", "classDef", "class ", "flowchart")): continue
        g = re.match(r"subgraph (\w+)", s)
        if g: stack.append(g[1]); groups[g[1]] = s; continue
        if s == "end": stack.pop(); continue
        core = re.sub(r'"[^"]*"', '""', s)
        if ARROW.search(core):
            t = re.sub(r'\(\[""\]\)|\[\[""\]\]|\[""\]|\|[^|]*\|', "", core)
            t = re.sub(r'(--|-\.)\s*""\s*(\.->|-->|---)', "-->", t)
            ids = [x.strip() for x in ARROW.split(t.replace("-.->", "-->"))]
            arrows += list(zip(ids, ids[1:]))
            continue
        n = re.match(r'(\w+)(\[\[?|\(\[)"', s)
        if n: boxes[n[1]] = (s, stack[-1] if stack else None)
    return boxes, groups, arrows

full_boxes, full_groups, full_arrows = parse(read("docs/diagrams/visual-master/visual-master.mmd"))
boxes, groups, arrows = {}, {}, []
files = sorted(f for f in glob.glob("docs/diagrams/visual-master/parts/*.md") if not f.endswith("README.md"))
for f in files:
    for b in blocks(read(f)):
        x, y, z = parse(b); boxes.update(x); groups.update(y); arrows += z
print("[2] parts against the full source | part files", len(files))
print("    groups: full", len(full_groups), "parts", len(groups), "| missing", sorted(set(full_groups) - set(groups)))
print("    boxes with own line: full", len(full_boxes), "parts", len(boxes), "| extra", sorted(set(boxes) - set(full_boxes)),
      "| text or group differs", [k for k in boxes if boxes[k] != full_boxes.get(k)])
used = {i for pair in full_arrows for i in pair}
print("    box ids in the full source and in no part:", sorted((set(full_boxes) | used) - set(boxes)))
where = lambda i: full_boxes.get(i, (None, None))[1]
within = sum(1 for a, b in full_arrows if where(a) and where(a) == where(b))
print("    arrows: full", len(full_arrows), "| inside one group", within, "| other", len(full_arrows) - within,
      "| in the parts", len(arrows))
readme = read("docs/diagrams/visual-master/parts/README.md")
print("    README says:", [l for l in readme.split("\n") if l.startswith("Arrows")])
