"""
sync_engine.indexed_store
──────────────────────────
Generic, reusable "smart shelf" primitive — NOT specific to inventory.

Any department in this codebase that keeps a dict of records and also needs
a fast reverse lookup on some derived key ("does a record with X already
exist?") has historically hit the same disease: the reverse-lookup index is
built as a second, separate structure, and it goes stale the moment any
writer updates the records dict without remembering to also update the
index. That was Issue 1 -> Issue 4 in the inventory department, in full.

IndexedDict is the structural fix, generalized so any future department can
reuse it instead of reinventing (and re-breaking) the same pattern:

- It IS a dict (subclasses dict) — every existing caller's code
  (`store[uid] = meta`, `store.pop(uid, None)`, `store.get(uid)`,
  `for uid, meta in store.items()`, `json.dumps(store)`) keeps working
  completely unmodified. No call site anywhere needs to change just to
  adopt this.
- Filing a record and indexing it are the SAME action, enforced inside
  __setitem__/pop/__delitem__ themselves — there is no separate "please
  also update the index" step left for any caller to forget.
- A record that already exists at a given key, when overwritten with a new
  value, has its OLD index entry evicted before the NEW one is added — so
  replacing a whole record (not mutating a field in place) is always safe
  and always correct. This is why the one behavioral rule paired with this
  primitive is: never mutate a fetched record in place; build a new record
  and reassign it. (See sync_ops.py::sync_move / apply_ops.py::_apply_move
  for the two places in this codebase that needed that one-line change.)
- Every mutation is wrapped in a private, per-store lock — just a brief
  "one writer at a time" turnstile around the file+index step, not a
  project-wide or company-wide lock. Each store manages its own instant of
  exclusivity independently, so stores never contend with each other and
  the fast path stays fast under concurrent writers (e.g. the 5-way
  chunk-upload thread pool).

Usage pattern for a new department later:

    shared_index: dict[tuple, str] = {}
    lock = threading.RLock()
    my_records = IndexedDict(key_fn=lambda meta: (meta.get("type"), meta.get("name")),
                              index=shared_index, lock=lock)

Then `my_records[uid] = meta` keeps `shared_index` correct automatically,
for every writer, forever, with no training and no bell to ring.
"""
import threading


class IndexedDict(dict):
    """A dict that keeps an external reverse-lookup index in sync with
    itself as an intrinsic part of every write — not as a second step."""

    def __init__(self, key_fn, index: dict, lock: "threading.RLock"):
        """
        key_fn: callable(meta) -> hashable key used in `index`.
                For inventory: lambda meta: (item_type, meta.get("parent_id"), meta.get("name"))
        index:  the shared reverse-lookup dict this store keeps in sync.
                Multiple IndexedDicts (e.g. "files" and "folders" for the
                same project) can safely share one `index` and one `lock`.
        lock:   shared re-entrant lock guarding the file+index step.
        """
        super().__init__()
        self._key_fn = key_fn
        self._index = index
        self._lock = lock

    def _index_key(self, meta):
        try:
            return self._key_fn(meta)
        except Exception:
            return None

    def __setitem__(self, uid, meta):
        with self._lock:
            old = dict.get(self, uid)
            if old is not None:
                old_key = self._index_key(old)
                if old_key is not None:
                    self._index.pop(old_key, None)
            dict.__setitem__(self, uid, meta)
            new_key = self._index_key(meta)
            if new_key is not None:
                self._index[new_key] = uid

    def __delitem__(self, uid):
        with self._lock:
            old = dict.get(self, uid)
            dict.__delitem__(self, uid)
            if old is not None:
                old_key = self._index_key(old)
                if old_key is not None:
                    self._index.pop(old_key, None)

    def pop(self, uid, *default):
        with self._lock:
            old = dict.get(self, uid)
            result = dict.pop(self, uid, *default)
            if old is not None:
                old_key = self._index_key(old)
                if old_key is not None:
                    self._index.pop(old_key, None)
            return result

    def setdefault(self, uid, default=None):
        # Only relevant if uid absent; if present, no index change needed.
        with self._lock:
            if uid in self:
                return dict.__getitem__(self, uid)
            self[uid] = default
            return default

    def update(self, *args, **kwargs):
        with self._lock:
            other = dict(*args, **kwargs)
            for uid, meta in other.items():
                self[uid] = meta

    def clear(self):
        with self._lock:
            for uid in list(self.keys()):
                del self[uid]

    def get_or_create(self, lookup_key, factory):
        """Atomic find-or-create against this shelf's index.

        FOLLOW-UP FIX (closes a race __setitem__ alone does not close):
        a caller doing `existing = index.get(key); if not existing:
        create()` as two separate steps can still have two threads both
        see "not found" and both create a record for the same key — the
        index itself never goes stale, but the check-then-act at the
        call site can still race. This is the mechanism most likely to
        reproduce the 2026-07-18 incident under real concurrent load
        (5-way parallel upload workers hitting one brand-new subfolder
        at once), distinct from the stale-index trigger the first pass
        of this surgery closed.

        get_or_create() holds this shelf's lock across BOTH the check
        and the create, so "not found, so create" is one atomic step,
        not two. Two threads racing for the same lookup_key: exactly one
        creates, the other finds the winner's record and returns it —
        never two records for the same key.

        lookup_key: the exact tuple key_fn would produce for the record
                    being sought (e.g. (item_type, parent_id, name)).
        factory:    callable() -> (uid, meta) invoked ONLY if lookup_key
                    is not already present. Must not itself try to
                    acquire this shelf's lock.
        Returns (uid, created) where created is True only if this call
        was the one that made the record.
        """
        with self._lock:
            existing_uid = self._index.get(lookup_key)
            if existing_uid is not None:
                return existing_uid, False
            new_uid, meta = factory()
            dict.__setitem__(self, new_uid, meta)
            new_key = self._index_key(meta)
            if new_key is not None:
                self._index[new_key] = new_uid
            return new_uid, True
