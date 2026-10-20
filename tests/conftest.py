"""
tests/conftest.py
─────────────────
Shared test setup. Created in task 6D-1 for one job only: every test that
runs a real ServerThreadManager now writes the stop status file
(stop_status.json) and may touch force_stop.flag, so under pytest both are
redirected into the test's own temporary folder and nothing is left in the
project folder. (Task 10 will add the LOCAL_GATES save/restore fixture here
too.) Running a test file directly with `python tests/<file>.py` does not use
this file; delete a stray stop_status.json by hand if one appears.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest   # noqa: E402


@pytest.fixture(autouse=True)
def _isolate_stop_status_files(tmp_path, monkeypatch):
    from sync_engine import stop_status
    monkeypatch.setattr(stop_status, "STATUS_PATH", tmp_path / "stop_status.json")
    monkeypatch.setattr(stop_status, "FORCE_FLAG_PATH", tmp_path / "force_stop.flag")
    yield
