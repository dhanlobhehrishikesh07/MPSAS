"""Section 5 root-cause guide against code. Run from the repository root:  python audit/evidence/A5v_checks.py
Level: simulated (free RAM and core count are passed in; no real low-memory PC)."""
import logging, sys
sys.path.insert(0, ".")
logging.disable(logging.CRITICAL)
from sync_engine.calibration import compute_admission_ceiling, derive_floor
from sync_engine.gate import Gate

print("== guide 5A.2: floor <= ceiling * 0.5 for every calibrated gate")
print("derive_floor, three identical trials of 40:", derive_floor([40.0] * 3, 40.0))
print("== admission gate, floor built as in run_startup_calibration: min(ceiling, max(1, cores))")
for cores, free_mb in [(8, 4000), (8, 800), (8, 400), (12, 600)]:
    ceiling = compute_admission_ceiling(free_mb, logical_cores=cores)
    floor = min(ceiling, max(1.0, cores))
    gate = Gate("admission", floor=floor, safety_ceiling=ceiling)
    gate.current_limit = ceiling                      # gate has climbed to its ceiling
    for _ in range(gate.window.maxlen):
        gate.record_sample(False, 100.0)              # every sample fails
    after = gate.evaluate()
    print(f"cores={cores:2d} free={free_mb:4d}MB floor={floor:.2f} ceiling={ceiling:.2f} "
          f"after all-fail window={after:.2f} ({after / ceiling:.0%} of ceiling)")
