"""Pattern scan of every project file. Run from the repository root."""
import ast, csv, re
pats = {
 "private-key": r"-----BEGIN [A-Z ]*PRIVATE KEY", "google-api-key": r"AIza[0-9A-Za-z_\-]{35}",
 "oauth-secret": r"GOCSPX-[0-9A-Za-z_\-]{20,}|ya29\.[0-9A-Za-z_\-]{30,}", "github-token": r"gh[pousr]_[0-9A-Za-z]{30,}",
 "pickle-or-ipc": r"\bpickle\.|multiprocessing\.connection", "eval-exec": r"(?<![\w.])(eval|exec)\(",
 "shell": r"os\.system\(|shell\s*=\s*True", "subprocess": r"subprocess\.(Popen|run|call|check_output)",
 "tls-off": r"verify\s*=\s*False", "unsafe-yaml": r"yaml\.load\(",
}
paths = [r["path"] for r in csv.DictReader(open("audit/BASELINE.csv", encoding="utf-8-sig"))]
hits, bad, binary = {}, [], 0
for p in paths:
    b = open(p, "rb").read()
    if b"\0" in b: binary += 1; continue
    t = b.decode("utf-8-sig", "replace")
    if p.endswith(".py"):
        try: ast.parse(t)
        except SyntaxError as e: bad.append(f"{p}:{e.lineno}")
    for n, rx in pats.items():
        for i, line in enumerate(t.splitlines(), 1):
            if re.search(rx, line): hits.setdefault(n, []).append(f"{p}:{i}")
print(f"files {len(paths)} | binary, not scanned {binary} | python syntax errors {len(bad)}")
for x in bad: print("  syntax", x)
for n in pats:
    h = hits.get(n, []); live = [x for x in h if not x.startswith("docs/")]
    print(f"{n}: {len(h)} hits, {len(live)} outside docs/")
    for x in live: print("  ", x)
