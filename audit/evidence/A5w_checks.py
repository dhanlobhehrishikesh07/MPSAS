"""Section 6 guide against code. Run from the repository root:  python audit/evidence/A5w_checks.py
Level: simulated (real Gate and upload functions; fake Drive and Firebase)."""
import logging, os, sys, tempfile
from pathlib import Path
sys.path.insert(0, ".")
logging.disable(logging.CRITICAL)
from sync_engine.gate import Gate
from sync_engine import state, sync_ops as S, apply_ops as A

print("== 6A.3: 'no discontinuity at n=20' (20 samples: 1 s, but the 5th and 10th take 10 s; bootstrap 1 s)")
g = Gate("bandwidth", 1, 100); g.seed_bootstrap(1.0)
for i in range(1, 21):
    g.record_sample(True, 10000.0 if i in (5, 10) else 1000.0)
    if i == 19: print(f"after 19 samples: {g.current_p95_latency_seconds():.2f} s")
print(f"after 20, before evaluate(): {g.current_p95_latency_seconds():.2f} s")
g.evaluate()
print(f"after 20 and evaluate():     {g.current_p95_latency_seconds():.2f} s")

print("== failed sample with latency 0 (probe or Drive service failure) on the latency estimate")
g = Gate("bandwidth", 1, 100); g.seed_bootstrap(8.0)
for _ in range(10): g.record_sample(True, 8000.0)
before = g.current_p95_latency_seconds()
for _ in range(5): g.record_sample(False, 0.0)
print(f"estimate {before:.2f} s -> {g.current_p95_latency_seconds():.2f} s after five 0 ms failures")

print("== upload: network always fails, local reads succeed; what the disk_io gate sees")
S.CHUNK_SIZE = 256
path = Path(tempfile.mkdtemp()) / "f.bin"; path.write_bytes(b"x" * 256 * 20)
state.LOCAL_GATES.clear()
state.LOCAL_GATES.update({k: Gate(k, 1, 64) for k in ("bandwidth", "disk_io")})
for gate in state.LOCAL_GATES.values(): gate.current_limit = 32.0
S.get_drive_service = lambda: "svc"
def refused(*a):
    import time; time.sleep(0.001); return None
S.drive_upload_chunk = refused
S._upload_file_chunks("p", "u", path, 20, {"name": "f.bin", "size_bytes": 5120, "total_chunks": 20})
d = state.LOCAL_GATES["disk_io"]
fails = sum(1 for ok, _ in d.window if not ok)
print(f"disk_io window: {fails} of {len(d.window)} samples marked failed; limit 32 -> {d.evaluate():.0f}")

print("== 6C.3: total wait before giving up on a target that never appears")
waits = []
A.time.sleep, real = waits.append, A.time.sleep
A.report_chunk_result = lambda *a: None
A._write_chunk_with_backoff(Path(tempfile.mkdtemp()) / "missing.part", b"x", 0, "u")
A.time.sleep = real
print(f"delays {waits} = {sum(waits)} s (guide says 0.5+1+2+4+8 = 15.5 s)")
