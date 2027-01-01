"""A5 part 26: verify_dataset in the archived test_gui.py copies. Run from the repository root (needs tkinter, no window)."""
import os, pathlib, runpy, shutil, sys, tempfile, threading, time
sys.dont_write_bytecode = True
base = pathlib.Path("docs/archive/local-copy-2026-12-28/files")
for name in ("2026-07-18_07-32-08_MPSAS_test_gui.py", "2026-07-19_19-06-48_MPSAS_test_gui.py"):
    m = runpy.run_path(str(base / name), run_name="archived")
    tmp = pathlib.Path(tempfile.mkdtemp()); src = tmp / "src"; quiet = lambda s: None; stop = threading.Event()
    cfg = dict(outdir=str(src), target_minutes=0.06, assumed_files_per_hour=10000, small_min_kb=1, small_max_kb=1,
               small_count_buffer=1.0, huge_single_gb=0.00001, large_burst_count=1, large_burst_min_gb=0.00001,
               large_burst_max_gb=0.00001, seed=1, mixed_enabled=False, mixed_target_minutes=0, mixed_huge_gb=0)
    receipt = m["generate_dataset"](cfg, quiet, stop)["_receipt_path"]
    n = 10
    good = tmp / "laid_out"; shutil.copytree(src / "small_file_burst", good)
    for f in list((src / "huge_single_payload").iterdir()) + list((src / "large_file_burst").iterdir()):
        shutil.copy2(f, good / f.name)

    def run(dest, start=None, end=None):
        r = m["verify_dataset"](receipt, str(dest), start, end, quiet, stop)
        s = r["small_file_burst"]
        return (f"overall_pass={r['overall_pass']} missing={len(s['missing'])}/{s['expected']} "
                f"files_per_hour={s['files_per_hour']:.0f} source={s['elapsed_source']}")

    print(name)
    now = time.time()
    print("  layout the tool expects, 10,000/h :", run(good, now, now + n / 10000 * 3600))
    print("  same files, run at 20,000/h       :", run(good, now, now + n / 20000 * 3600))
    whole = tmp / "whole"; shutil.copytree(src, whole)
    print("  whole output folder copied        :", run(whole, now, now + n / 10000 * 3600))
    (good / "unexpected.bin").write_bytes(b"x"); shutil.copy2(good / "huge_single.bin", good / "huge_single (1).bin")
    print("  with two extra files              :", run(good, now, now + n / 10000 * 3600))
    for i, f in enumerate(sorted((good / "shard_000").iterdir())):
        os.utime(f, (1000 + i * 0.4, 1000 + i * 0.4))
    print("  no timer, old mtimes kept         :", run(good))
