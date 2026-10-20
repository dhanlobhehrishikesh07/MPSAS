"""
tests/test_pending_desk.py
──────────────────────────
Task 6B: sync_engine.pending.PendingDesk, the in-memory ledger of accepted
file-level work that is saved at stop and loaded at start.

Run with pytest, or one file on its own:  python tests/test_pending_desk.py
"""
import json
import os
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sync_engine import pending                                  # noqa: E402
from sync_engine.pending import PendingDesk, FORMAT_VERSION      # noqa: E402


def _desk(tmp_path, name="pending_work.json"):
    return PendingDesk(path=tmp_path / name), tmp_path / name


def _up(desk, i, **kw):
    return desk.add(f"upload:P:k{i}", "upload", "P", path=f"/data/f{i}.bin",
                    parent_uuid="root", path_key=f"k{i}", name=f"f{i}.bin", **kw)


def _down(desk, i):
    return desk.add(f"download:P:u{i}", "download", "P", file_uuid=f"u{i}", gsid="g1", name=f"d{i}.bin")


def test_add_done_and_duplicates(tmp_path):
    d, _ = _desk(tmp_path)
    assert _up(d, 1) is True
    assert _up(d, 1) is False, "the same id is recorded once"
    assert _down(d, 1) is True
    assert d.count() == 2
    e = d.get("upload:P:k1")
    assert e["reason"] == "queued" and e["kind"] == "upload" and e["project"] == "P"
    assert d.set_reason("upload:P:k1", "not_started") is True
    assert d.get("upload:P:k1")["reason"] == "not_started"
    assert d.set_reason("nope", "x") is False
    assert d.done("upload:P:k1") is True
    assert d.done("upload:P:k1") is False
    assert d.count() == 1


def test_nothing_touches_the_disk_while_files_flow(tmp_path):
    d, f = _desk(tmp_path)
    for i in range(50):
        _up(d, i)
    for i in range(0, 50, 2):
        d.done(f"upload:P:k{i}")
    assert not f.exists(), "Level 0 writes only at save()"


def test_save_then_load_round_trip(tmp_path):
    d, f = _desk(tmp_path)
    _up(d, 1)
    _down(d, 2)
    d.set_reason("download:P:u2", "interrupted")
    assert d.save() == f and f.exists()
    raw = json.loads(f.read_text(encoding="utf-8"))
    assert raw["format"] == FORMAT_VERSION and len(raw["entries"]) == 2
    d2 = PendingDesk(path=f)
    assert d2.load() == 2
    assert d2.get("download:P:u2")["reason"] == "interrupted"
    assert d2.get("upload:P:k1")["path"] == "/data/f1.bin"


def test_entries_hold_descriptions_only(tmp_path):
    d, f = _desk(tmp_path)
    _up(d, 1)
    _down(d, 1)
    d.save()
    text = f.read_text(encoding="utf-8")
    json.loads(text)
    for forbidden in ("function", "<lambda>", "0x", "bytes", "chunk_payload"):
        assert forbidden not in text


def test_empty_save_removes_the_file(tmp_path):
    d, f = _desk(tmp_path)
    _up(d, 1)
    d.save()
    assert f.exists()
    d.done("upload:P:k1")
    assert not f.exists(), "an empty desk keeps no file"
    assert d.save() is None and not f.exists()


def test_a_failed_save_never_replaces_the_good_file_and_leaves_no_temp(tmp_path, monkeypatch):
    d, f = _desk(tmp_path)
    _up(d, 1)
    d.save()
    d._persist = False          # a fresh run: nothing keeps the file in step yet
    good = f.read_text(encoding="utf-8")
    _up(d, 2)

    def boom(src, dst):
        raise OSError("disk full during rename")
    monkeypatch.setattr(pending.os, "replace", boom)
    try:
        d.save()
        assert False, "a failed save must raise so the caller records it"
    except OSError:
        pass
    monkeypatch.undo()
    assert f.read_text(encoding="utf-8") == good, "the previous complete file is untouched"
    assert not (tmp_path / "pending_work.json.tmp").exists()
    assert PendingDesk(path=f).load() == 1


def test_a_half_written_temp_file_is_ignored_and_removed_on_load(tmp_path):
    d, f = _desk(tmp_path)
    _up(d, 1)
    d.save()
    tmp = tmp_path / "pending_work.json.tmp"
    tmp.write_text('{"format": 1, "entries": [{"id": "upload:P:BROKEN"', encoding="utf-8")  # power cut mid-write
    d2 = PendingDesk(path=f)
    assert d2.load() == 1
    assert d2.get("upload:P:BROKEN") is None
    assert not tmp.exists()


def test_an_unreadable_file_is_moved_aside_and_the_engine_starts_empty(tmp_path):
    d, f = _desk(tmp_path)
    for junk in ("not json at all", "[1, 2, 3]", '{"format": 1, "entries": "x"}', ""):
        f.write_text(junk, encoding="utf-8")
        d2 = PendingDesk(path=f)
        assert d2.load() == 0, junk
        assert not f.exists() and (tmp_path / "pending_work.json.bad").exists()
        (tmp_path / "pending_work.json.bad").unlink()


def test_a_newer_format_file_is_moved_aside_not_overwritten(tmp_path):
    d, f = _desk(tmp_path)
    f.write_text(json.dumps({"format": FORMAT_VERSION + 1, "entries": []}), encoding="utf-8")
    d2 = PendingDesk(path=f)
    assert d2.load() == 0
    assert (tmp_path / "pending_work.json.newer-format").exists() and not f.exists()
    f.write_text(json.dumps({"format": 0, "entries": []}), encoding="utf-8")
    assert PendingDesk(path=f).load() == 0


def test_invalid_entries_are_skipped_good_ones_kept(tmp_path):
    d, f = _desk(tmp_path)
    good = {"id": "upload:P:ok", "kind": "upload", "project": "P", "path": "/x", "added_at": 1.0}
    bad = [{"kind": "upload", "project": "P", "path": "/x"},                      # no id
           {"id": "a", "kind": "weird", "project": "P"},                          # unknown kind
           {"id": "b", "kind": "upload", "project": "", "path": "/x"},            # no project
           {"id": "c", "kind": "upload", "project": "P"},                         # upload without path
           {"id": "d", "kind": "download", "project": "P"},                       # download without uuid
           "just a string", 7, None]
    f.write_text(json.dumps({"format": 1, "entries": bad + [good]}), encoding="utf-8")
    d2 = PendingDesk(path=f)
    assert d2.load() == 1 and d2.count() == 1 and d2.get("upload:P:ok")


def test_load_keeps_entries_already_on_the_desk(tmp_path):
    d, f = _desk(tmp_path)
    _up(d, 1)
    d.save()
    d2 = PendingDesk(path=f)
    d2.add("upload:P:k1", "upload", "P", path="/new/path.bin", reason_note="live")
    assert d2.load() == 0, "the id is already on the desk; the live entry wins"
    assert d2.get("upload:P:k1")["path"] == "/new/path.bin"


def test_a_straggler_finishing_after_the_save_updates_the_file(tmp_path):
    """The file must never keep an entry whose work did finish, or the next
    start would send that file again."""
    d, f = _desk(tmp_path)
    _up(d, 1)
    _up(d, 2)
    d.save()
    assert len(json.loads(f.read_text())["entries"]) == 2
    d.done("upload:P:k1")                         # a straggler ends after stop returned
    assert [e["id"] for e in json.loads(f.read_text())["entries"]] == ["upload:P:k2"]
    d.done("upload:P:k2")
    assert not f.exists()


def test_entries_resumed_after_a_load_are_removed_from_the_file_as_they_finish(tmp_path):
    d, f = _desk(tmp_path)
    for i in range(3):
        _up(d, i)
    d.save()
    d2 = PendingDesk(path=f)
    d2.load()
    d2.done("upload:P:k0")
    assert len(json.loads(f.read_text())["entries"]) == 2
    d2.done("upload:P:k1")
    d2.done("upload:P:k2")
    assert not f.exists(), "all resumed: the stale file is deleted"


def test_a_save_that_fails_inside_done_is_logged_not_raised(tmp_path, monkeypatch):
    d, f = _desk(tmp_path)
    _up(d, 1)
    _up(d, 2)
    d.save()

    def boom(src, dst):
        raise OSError("read-only disk")
    monkeypatch.setattr(pending.os, "replace", boom)
    assert d.done("upload:P:k1") is True, "done() sits on the transfer path and must never raise"
    monkeypatch.undo()
    assert d.count() == 1


def test_many_threads_add_and_done_consistently(tmp_path):
    d, f = _desk(tmp_path)
    errors = []

    def worker(base):
        try:
            for i in range(200):
                d.add(f"upload:P:t{base}-{i}", "upload", "P", path="/x", path_key="k")
                if i % 2 == 0:
                    d.done(f"upload:P:t{base}-{i}")
        except Exception as e:           # pragma: no cover
            errors.append(e)
    ts = [threading.Thread(target=worker, args=(b,)) for b in range(8)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert not errors
    assert d.count() == 8 * 100
    d.save()
    assert PendingDesk(path=f).load() == 800


def test_module_level_helpers_use_the_shared_desk(tmp_path, monkeypatch):
    monkeypatch.setattr(pending, "PENDING_PATH", tmp_path / "pending_work.json")
    pending.DESK.clear()
    try:
        assert pending.pending_count() == 0
        pending.DESK.add("upload:P:x", "upload", "P", path="/x")
        assert pending.pending_count() == 1
        assert pending.save_pending() == tmp_path / "pending_work.json"
        pending.DESK.clear()
        assert pending.load_pending() == 1 and pending.pending_count() == 1
    finally:
        pending.DESK.clear()


if __name__ == "__main__":
    sys.exit(__import__("pytest").main([__file__, "-q"]))
