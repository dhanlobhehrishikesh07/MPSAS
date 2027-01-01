"""A5 part 27: are lines logged just before os._exit written to disk? Uses a copy of debug_logger.py
in a temporary folder. Run from the repository root: python audit/evidence/A5zb_logexit.py"""
import pathlib, shutil, subprocess, sys, tempfile
src = pathlib.Path(__file__).resolve().parents[2] / "debug_logger.py"
for ending in ("pass", "os._exit(0)"):
    with tempfile.TemporaryDirectory() as tmp:
        shutil.copy(src, tmp)
        code = f"import os, debug_logger as log; log.info('LAST LINE BEFORE EXIT'); {ending}"
        subprocess.run([sys.executable, "-c", code], cwd=tmp, check=True)
        text = (pathlib.Path(tmp) / "logs" / "server_debug.log").read_text(encoding="utf-8")
        print(f"ends with '{ending}': line on disk = {'LAST LINE BEFORE EXIT' in text}")
