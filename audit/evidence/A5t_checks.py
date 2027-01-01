"""Rechecks the sync audit report's sums and the files the certificate names.
Run from the repository root (full history; needs openpyxl)."""
import subprocess, openpyxl

print("missing bytes", 54904600 - 54046497, "(report: 858103)")
print("files per second", round(307 / 115, 2), "| per hour", round(307 * 3600 / 115), "| MiB per second", round(54046497 / 115 / 1048576, 3))
print("15 s buckets sum", sum((10, 28, 61, 59, 75, 53, 16, 5)), "(files delivered: 307)")
names = subprocess.run(["git", "log", "--all", "--name-only", "--format="], capture_output=True, text=True).stdout.split("\n")
for key in ("functions", "audit_checklist", "audit-checklist", "batching", "audit_report.pdf", "audit-report.pdf"):
    print("history names with", key, ":", sorted({n for n in names if key in n.lower()}))
book = openpyxl.load_workbook("docs/history/reference/functions-list.xlsx", read_only=True)
for sheet in book:
    rows = [r for r in sheet.iter_rows(values_only=True) if any(c not in (None, "") for c in r)]
    print("sheet", sheet.title, "| non-empty rows", len(rows), "| header", rows[0] if rows else None)
