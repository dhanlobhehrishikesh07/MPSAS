"""Exit 1 if the audit records are broken. Run from anywhere: python audit/tools/check_audit.py [git-ref]"""
import csv, io, json, subprocess, sys
from common import AUDIT, git, project_files, file_hash, read

errors = []
ref = sys.argv[1] if len(sys.argv) > 1 else "HEAD"
state = json.loads((AUDIT / "STATE.json").read_text(encoding="utf-8"))
if state.get("mode") not in ("audit", "fix"):
    errors.append("STATE.json: mode must be audit or fix")

tables = {n: read(f"registers/{n}.csv") for n in ("COVERAGE", "REQUIREMENTS", "TRACE", "FINDINGS", "RISKS", "DECISIONS")}
keys = {"COVERAGE": "path", "REQUIREMENTS": "id", "FINDINGS": "id", "RISKS": "id", "DECISIONS": "id"}
ids = {}
for name, key in keys.items():
    seen = [r[key] for r in tables[name]]
    ids[name] = set(seen)
    errors += [f"{name}: duplicate {v}" for v in sorted(set(seen)) if seen.count(v) > 1]
    # nothing recorded earlier may disappear
    try:
        old = git("show", f"{ref}:{AUDIT.name}/registers/{name}.csv")
    except subprocess.CalledProcessError:
        if ref != "HEAD":
            errors.append(f"cannot read {name} at {ref}")
        continue
    errors += [f"{name}: {r[key]} was deleted" for r in csv.DictReader(io.StringIO(old.lstrip("\ufeff")))
               if r[key] not in ids[name]]

for r in tables["COVERAGE"]:
    if r["depth"] not in ("TBD", "D1", "D2", "D3") or r["status"] not in ("TODO", "PARTIAL", "DONE", "NA"):
        errors.append(f"COVERAGE: bad depth or status for {r['path']}")
    elif r["status"] == "DONE" and r["depth"] == "TBD":
        errors.append(f"COVERAGE: {r['path']} is DONE without a depth")
for r in tables["FINDINGS"]:
    i, s = r["id"], r["status"]
    if r["severity"] not in ("S1", "S2", "S3", "S4") or s not in ("LEAD", "CONFIRMED", "FIXED", "VERIFIED", "REJECTED"):
        errors.append(f"{i}: bad severity or status")
    if s in ("CONFIRMED", "FIXED", "VERIFIED") and (not r["evidence"].strip() or r["level"] not in ("reading", "simulated", "real")):
        errors.append(f"{i}: {s} needs evidence and a level")
    if s == "REJECTED" and not r["note"].strip():
        errors.append(f"{i}: REJECTED needs a reason in note")
    if r["requirement"] and r["requirement"] not in ids["REQUIREMENTS"]:
        errors.append(f"{i}: unknown requirement {r['requirement']}")
for r in tables["TRACE"]:
    if r["req"] not in ids["REQUIREMENTS"]:
        errors.append(f"TRACE: unknown requirement {r['req']}")
    if r["verdict"] not in ("", "MET", "PARTLY", "NOT MET", "MISSING", "NOT CHECKED"):
        errors.append(f"TRACE: bad verdict for {r['req']}")
    if r["verdict"] in ("MET", "PARTLY", "NOT MET") and not r["evidence"].strip():
        errors.append(f"TRACE: {r['req']} has a verdict without evidence")

for r in read("evidence/MANIFEST.csv"):
    p = f"{AUDIT.name}/evidence/{r['path']}"
    if not (AUDIT / "evidence" / r["path"]).is_file():
        errors.append(f"evidence missing: {r['path']}")
    elif file_hash(p) != r["hash"]:
        errors.append(f"evidence changed: {r['path']}")
listed = {r["path"] for r in read("evidence/MANIFEST.csv")} | {"MANIFEST.csv"}
for f in (AUDIT / "evidence").rglob("*"):
    rel = f.relative_to(AUDIT / "evidence").as_posix()
    if f.is_file() and rel not in listed and "__pycache__" not in rel:
        errors.append(f"evidence not listed: {rel}")

if (AUDIT / "BASELINE.csv").exists():
    base = {r["path"]: r["hash"] for r in read("BASELINE.csv")}
    now = project_files()
    errors += [f"no coverage row: {p}" for p in now if p not in ids["COVERAGE"]]
    if state.get("mode") == "audit":
        errors += [f"removed during audit: {p}" for p in base if p not in now]
        errors += [f"added during audit: {p}" for p in now if p not in base]
        errors += [f"changed during audit: {p}" for p in now if p in base and file_hash(p) != base[p]]
elif state.get("next") != "A0" or state.get("done"):
    errors.append("BASELINE.csv is missing")

for e in errors:
    print("ERROR:", e)
done = sum(r["status"] in ("DONE", "NA") for r in tables["COVERAGE"])
print(f"audit check: {'FAILED' if errors else 'OK'} | files {done}/{len(tables['COVERAGE'])} | findings {len(tables['FINDINGS'])}")
sys.exit(1 if errors else 0)
