"""A5 part 28: register_project when this device's cache does not yet hold an existing project.
Real register_project; fake database reference with multi-path update; temp folder.
Run from the repository root: python audit/evidence/A5zc_project.py   (level: simulated)"""
import os, sys, tempfile
from pathlib import Path
sys.path.insert(0, os.getcwd())
from sync_engine import infra_stream as S
remote = {"Projects/demo": {"id": 1, "creator": "device-A"},
          "ProjectSync/demo/inventory": {"files": {"u1": {"name": "doc.txt"}}, "folders": {}}}
class Ref:
    def update(self, d): remote.update(d)
S.SERVER_DIR = Path(tempfile.mkdtemp()); S.ensure_dirs = lambda: None
S._fb_ref = lambda path: Ref(); S.get_device_name = lambda: "device-B"; S._now = lambda: "now"
S.LIVE_STATE["projects"] = {}                                   # stream not loaded yet
print("before:", remote["Projects/demo"]["creator"], list(remote["ProjectSync/demo/inventory"]["files"]))
print("result:", S.register_project("demo"))
print("after: ", remote["Projects/demo"]["creator"], list(remote["ProjectSync/demo/inventory"]["files"]))
