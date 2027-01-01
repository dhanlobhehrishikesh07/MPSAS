"""A5 part 29: which functions in the current code have no row in functions-list.xlsx, and the reverse.
Run from the repository root: python audit/evidence/A5zd_coverage.py (needs openpyxl)"""
import ast, collections, pathlib, openpyxl
ws = openpyxl.load_workbook("docs/history/reference/functions-list.xlsx", read_only=True)["Functions"]
rows = collections.Counter((r[0], r[2].split(".")[-1]) for r in ws.iter_rows(min_row=2, values_only=True))
code = collections.Counter()
for p in pathlib.Path(".").rglob("*.py"):
    if p.parts[0] in ("audit", "docs", ".git"):
        continue
    for n in ast.walk(ast.parse(p.read_text(encoding="utf-8-sig"))):
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
            code[(p.as_posix(), n.name)] += 1
listed = {f for f, _ in rows}
files = {f for f, _ in code}
print("workbook rows:", sum(rows.values()), "| functions in current code:", sum(code.values()))
print("in code, not in workbook:", sum((code - rows).values()), "| in workbook, not in code:", sum((rows - code).values()))
print("code files with no row at all:", len(files - listed))
for f in sorted(files - listed):
    print("  ", f, sum(v for (g, _), v in code.items() if g == f))
