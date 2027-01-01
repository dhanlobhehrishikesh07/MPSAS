"""A5 part 29: version_report.pdf summary table against git tags v01-v72, and a secret and personal-data
scan of the PDF and workbook text. Run from the repository root: python audit/evidence/A5zd_report.py
(level: static comparison; needs pdftotext and openpyxl)"""
import pathlib, re, subprocess, openpyxl
def run(*a): return subprocess.run(a, capture_output=True, text=True, check=True).stdout
pdf = run("pdftotext", "-layout", "docs/history/version_report.pdf", "-")
rows = re.findall(r"^\s*(\d+)\s+(\d\d \w{3}) \d\d:\d\d\s+V\d+\s+\d+ \(\d+\)\s+(\d+)\s+(\d+)\s+\+(\d+) / -(\d+)",
                  pdf.split("Full version log")[0], re.M)
bad = []
for n, date, py, tests, add, sub in rows:
    t = f"v{int(n):02d}"
    files = [f for f in run("git", "ls-tree", "-r", "--name-only", t).split("\n") if f.endswith(".py")]
    # the tags keep the visualizer in gate_visualizer/ from v55; the report counts one saved folder
    vis = 55 <= int(n) <= 58
    files = [f for f in files if f.startswith("gate_visualizer/") == vis]
    nt = sum(1 for f in files if (f.startswith("tests/") and f.split("/")[-1].startswith("test_")) or f == "vtest_race_suite.py")
    d = run("git", "log", "-1", "--format=%ad", "--date=format:%d %b", t).strip()
    got = (d, len(files), nt)
    if got != (date, int(py), int(tests)):
        bad.append((t, "report", (date, int(py), int(tests)), "tag", got))
print(f"summary rows read: {len(rows)} of 72 | rows whose date, .py count or test count differ from the tag: {len(bad)}")
for b in bad: print("  ", *b)
wb = openpyxl.load_workbook("docs/history/reference/functions-list.xlsx")
book = "\n".join(str(c.value) for ws in wb for r in ws.iter_rows() for c in r if c.value is not None)
pats = {"private-key": r"-----BEGIN [A-Z ]*PRIVATE KEY", "google-api-key": r"AIza[0-9A-Za-z_\-]{35}",
        "oauth-secret": r"GOCSPX-[0-9A-Za-z_\-]{20,}|ya29\.[0-9A-Za-z_\-]{30,}", "github-token": r"gh[pousr]_[0-9A-Za-z]{30,}",
        "email": r"[\w.+-]+@[\w-]+\.\w{2,}", "user-path": r"[A-Z]:\\Users\\|/home/\w+/", "database-url": r"firebaseio\.com|firebasedatabase\.app"}
for name, text in (("version_report.pdf", pdf), ("functions-list.xlsx", book)):
    print(name, {k: len(re.findall(v, text)) for k, v in pats.items()})
