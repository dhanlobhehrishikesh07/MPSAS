"""
sync_engine.pending
───────────────────
The pending desk (task 6B, Level 0): a small in-memory ledger of file-level
work that has been accepted but not finished, saved to disk when the engine
stops and read back when it starts.

An entry DESCRIBES work, it never holds code or chunks:

    upload    id, project, path, parent_uuid, path_key, name, reason, added_at
    download  id, project, file_uuid, gsid, name, reason, added_at

    reason: queued (accepted, not finished), not_started (removed from a
            queue at stop), refused_closing (the pool was closed),
            interrupted (stopped by the hard stage)

Life of an entry: add() when a file task is accepted, done() when it ends
for any reason except a stop. Whatever is still on the desk when the engine
stops is what the saved file holds. Nothing is written to disk while files
are flowing, so this costs the transfer path nothing. A later write-ahead log
(Level 1) belongs BEHIND add() and done() and changes nothing else.

File: pending_work.json next to the code (PENDING_PATH), local, never synced.
Written as temp file, flush, fsync, then os.replace, so a power cut leaves
either the old complete file or the new complete file. A stale .tmp is
ignored and removed. An unreadable file or one with a newer format version is
moved aside (.bad / .newer-format) and ignored with a warning; the engine
always starts.

After a save, a straggler that finishes late calls done() and the file is
rewritten, so a file that did finish is never resent. Same after a load while
entries remain. When the desk becomes empty the file is deleted.
"""
import json
import os
import threading
import time
from pathlib import Path

import debug_logger as log

FORMAT_VERSION = 1
PENDING_PATH = Path(__file__).resolve().parent.parent / "pending_work.json"
KINDS = ("upload", "download")
_REQUIRED = {"upload": ("path",), "download": ("file_uuid",)}


class PendingDesk:

    def __init__(self, path=None):
        self._lock = threading.RLock()
        self._entries: dict[str, dict] = {}
        self._path = path
        self._persist = False       # True: keep the file in step with the desk

    def _file(self) -> Path:
        return Path(self._path) if self._path else Path(PENDING_PATH)

    # ── the three calls the engine uses ─────────────────────────────

    def add(self, entry_id: str, kind: str, project: str, **fields) -> bool:
        """Record accepted work. False (and no change) if the id is already
        on the desk, so a resubmitted file is not recorded twice."""
        with self._lock:
            if entry_id in self._entries:
                return False
            self._entries[entry_id] = {"id": entry_id, "kind": kind, "project": project,
                                       "reason": "queued", "added_at": round(time.time(), 3),
                                       **fields}
            self._sync_file_locked()
            return True

    def done(self, entry_id: str) -> bool:
        """The work ended (finished, or failed for a reason that is not a stop)."""
        with self._lock:
            if self._entries.pop(entry_id, None) is None:
                return False
            self._sync_file_locked()
            return True

    def set_reason(self, entry_id: str, reason: str) -> bool:
        with self._lock:
            e = self._entries.get(entry_id)
            if e is None:
                return False
            e["reason"] = reason
            self._sync_file_locked()
            return True

    # ── reading ─────────────────────────────────────────────────────

    def get(self, entry_id: str):
        with self._lock:
            e = self._entries.get(entry_id)
            return dict(e) if e else None

    def entries(self) -> list:
        with self._lock:
            return sorted((dict(e) for e in self._entries.values()), key=lambda e: e["added_at"])

    def count(self) -> int:
        with self._lock:
            return len(self._entries)

    def clear(self) -> None:
        """Forget everything in memory (tests, or after the owner discards the list)."""
        with self._lock:
            self._entries.clear()
            self._persist = False

    # ── disk ────────────────────────────────────────────────────────

    def _sync_file_locked(self) -> None:
        if not self._persist:
            return
        try:
            self._write_locked()
        except Exception as e:
            log.error(f"[Pending] could not update {self._file().name}: {e}", exc_info=True)

    def _write_locked(self):
        path = self._file()
        if not self._entries:
            if path.exists():
                path.unlink()
            tmp = path.with_name(path.name + ".tmp")
            if tmp.exists():
                tmp.unlink()
            self._persist = False
            return None
        data = {"format": FORMAT_VERSION,
                "saved_at": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()) + " UTC",
                "entries": sorted(self._entries.values(), key=lambda e: e["added_at"])}
        tmp = path.with_name(path.name + ".tmp")
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=1)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except Exception:
            try:
                if tmp.exists():
                    tmp.unlink()
            except Exception:
                pass
            raise
        return path

    def save(self):
        """Write the desk to disk (atomic). Returns the path, or None when
        the desk is empty (the file is then removed). Afterwards the file is
        kept in step with the desk, so a late finisher cannot cause a resend."""
        with self._lock:
            self._persist = True
            path = self._write_locked()
            if path is not None:
                log.info(f"[Pending] saved {len(self._entries)} entr(y/ies) to {path.name}")
            else:
                log.info("[Pending] nothing pending; no file kept")
            return path

    def _move_aside(self, path: Path, suffix: str) -> None:
        dest = path.with_name(path.name + suffix)
        try:
            os.replace(path, dest)
        except Exception as e:
            log.error(f"[Pending] could not move {path.name} aside: {e}")

    def load(self) -> int:
        """Read the saved file into the desk (entries already on the desk
        win). Returns how many entries were loaded. Never raises."""
        with self._lock:
            self._persist = False
            path = self._file()
            tmp = path.with_name(path.name + ".tmp")
            try:
                if tmp.exists():
                    log.warning(f"[Pending] removing a leftover {tmp.name} (an interrupted save)")
                    tmp.unlink()
            except Exception as e:
                log.warning(f"[Pending] could not remove {tmp.name}: {e}")
            if not path.exists():
                return 0
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(raw, dict) or not isinstance(raw.get("entries"), list):
                    raise ValueError("not a pending-work file")
            except Exception as e:
                log.warning(f"[Pending] {path.name} is unreadable ({e}); moved aside as .bad, starting empty")
                self._move_aside(path, ".bad")
                return 0
            fmt = raw.get("format")
            if not isinstance(fmt, int) or fmt > FORMAT_VERSION or fmt < 1:
                log.warning(f"[Pending] {path.name} has format {fmt!r}, this engine reads "
                            f"{FORMAT_VERSION}; moved aside as .newer-format, starting empty")
                self._move_aside(path, ".newer-format")
                return 0
            n = 0
            for e in raw["entries"]:
                if not self._valid(e):
                    log.warning(f"[Pending] skipped an invalid entry: {str(e)[:120]}")
                    continue
                if e["id"] not in self._entries:
                    self._entries[e["id"]] = dict(e)
                    n += 1
            self._persist = bool(self._entries)
            log.info(f"[Pending] loaded {n} entr(y/ies) from {path.name}")
            return n

    @staticmethod
    def _valid(e) -> bool:
        if not isinstance(e, dict):
            return False
        if not isinstance(e.get("id"), str) or e.get("kind") not in KINDS:
            return False
        if not isinstance(e.get("project"), str) or not e["project"]:
            return False
        if not isinstance(e.get("added_at"), (int, float)):
            e["added_at"] = time.time()
        e.setdefault("reason", "queued")
        return all(isinstance(e.get(k), str) and e[k] for k in _REQUIRED[e["kind"]])


DESK = PendingDesk()


def load_pending() -> int:
    return DESK.load()


def save_pending():
    return DESK.save()


def pending_count() -> int:
    return DESK.count()
