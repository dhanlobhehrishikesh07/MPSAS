"""Freeze the project files for this round and add missing coverage rows."""
from common import project_files, file_hash, read, write

files = project_files()
write("BASELINE.csv", ["path", "hash"], [{"path": p, "hash": file_hash(p)} for p in files])
rows = read("registers/COVERAGE.csv")
known = {r["path"] for r in rows}
rows += [{"path": p, "depth": "TBD", "status": "TODO", "note": ""} for p in files if p not in known]
write("registers/COVERAGE.csv", ["path", "depth", "status", "note"], rows)
print(f"baseline: {len(files)} files")
