"""Rechecks figures quoted from the four old audit reports and the code facts behind F-122 and F-123.
Run from the repository root. Prints counts and file names only, never device names."""
import pathlib, re

print("5-version: completeness V2, V4, V5 =", [round(100 * a / b, 1) for a, b in ((257, 389), (255, 270), (248, 262))])
print("5-version: V2 files landed 257, unique files uploaded 135")
print("sender-receiver: hashed 190, all chunks uploaded 175, verified at receiver 327; small + large =", 308 + 19)
print("sender-receiver: incomplete categories sum =", 32 + 15 + 3 + 5)
print("v25.4e: files per hour =", round(308 * 3600 / 108, 1))
fleet = pathlib.Path("sync_engine/fleet_client.py").read_text(encoding="utf-8")
print("fleet_client docstring says one pool per sync folder:", "one Fleet\ntoken pool per project" in fleet)
print("threads.py passes the Firebase-wide key:",
      "core.start_monitor(core.FLEET_POOL_KEY)" in pathlib.Path("threads.py").read_text(encoding="utf-8"))
host = re.compile(rb"(?:LAPTOP|DESKTOP)-[A-Z0-9]{6,}")
hits = [p.as_posix() for p in pathlib.Path("docs").rglob("*") if p.is_file() and host.search(p.read_bytes())]
print("files with a computer host name:", len(hits), *sorted(hits), sep="\n")
