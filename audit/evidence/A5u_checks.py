"""Guide requirement: one slow chunk must never lower a limit (multigate guide 2.5). Run from the repository root."""
import sys, logging
sys.path.insert(0, ".")
logging.disable(logging.CRITICAL)
from sync_engine.gate import Gate

for slow in (0, 1, 2):
    gate = Gate("t", floor=1.0, safety_ceiling=100.0)
    gate.current_limit = 10.0
    for i in range(20):
        gate.record_sample(True, 60000.0 if i < slow else 100.0)
    new = gate.evaluate()
    print(f"window 20, all succeed, slow samples {slow}: limit 10.0 -> {new:.2f}, p95 {gate.p95_latency_ms:.0f} ms")
