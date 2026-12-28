> **Document status: Partly old.** See the [register](docs/governance/DOCUMENT_REGISTER.md).

# core.py → sync_engine/ — what was done and why

## 1. Were the audit report and the modularization plan correct?

**Yes, both check out.** I independently re-derived the function inventory from
core.py with Python's `ast` module (not text search, so it's immune to the
"def" vs "default" false-positive the audit report calls out) and got the
same shape the audit describes: 116 definitions (1 class + 113 functions/
methods + 2 nested closures) across 2,480 lines. The plan's 16-module,
5-layer layout and its function→module mapping matched the actual call
graph in every case I checked against the real source.

The plan's core engineering claim — *splitting files into modules is free
at runtime because Python resolves `import`/attribute access via one dict
lookup, cached in `sys.modules` after the first import* — is correct and is
exactly why this split changes nothing about latency, threading, or the
Firebase/Drive round-trips that actually dominate this app's cost.

## 2. What I did

Applied the plan exactly as written, in the order it specifies (§6):
config/utils → state → firebase_client/drive_client → the 3 index modules →
sync_ops/apply_ops/replay → watcher/infra_stream/stream_bridge/
reconciliation/janitor → facade. Every function body was extracted via
`ast`-derived line spans (not manual retyping), so the logic inside each
function is byte-for-byte the original code — only `import` headers were
added, and shared globals were relocated per the plan's layering rule.

The old `core.py` is now a **facade** (per plan §4) — `import core` still
works unchanged everywhere (`gui.py`, `threads.py`, `main.py`,
`initiator.py`, `scl_handlers/`). I verified this by parsing every one of
those files with `ast` and confirming every `core.X` attribute they
reference resolves against the new package.

## 3. Three real bugs the plan's high-level design doesn't call out

The plan's philosophy section is right in spirit ("keep locks centralized,
share dicts by reference"), but a few concrete spots in the *actual* code
would have broken silently on a naive line-by-line split. I found and fixed
these while assembling the modules — they're the reason this isn't just a
mechanical copy-paste job:

**a) `APP_DIR` path resolution.**
The original `APP_DIR = Path(__file__).parent.resolve()` worked because
`core.py` lived at the project root. Moved verbatim into
`sync_engine/config.py`, `__file__` now points one directory deeper, so
`APP_DIR` (and everything derived from it — `SERVER_DIR`, the Firebase key
path, the Drive token path) would silently point *inside* the package
instead of at the project root. Fixed by going up two parents instead of
one, with a comment explaining why. Verified: `core.APP_DIR` now resolves
to the project root, not `sync_engine/`.

**b) `_firebase_error` going stale.**
`gui.py` reads `core._firebase_error` directly as an attribute, and
`init_firebase()` updates it via `global _firebase_error; _firebase_error =
...`. A plain `from sync_engine.firebase_client import _firebase_error` in
the facade would only capture the value *at import time* (`""`, forever) —
gui.py would never see a real error message again. Containers (dicts,
locks, sets) survive this kind of split fine because they're only ever
*mutated*; plain rebound scalars don't. Fixed with a `__getattr__` (PEP 562)
fallback in `core.py` that forwards any attribute it doesn't already have
to the module that actually owns it, live, on every access. Verified: set a
fake bad key path, called `core.init_firebase(...)`, and confirmed
`core._firebase_error` reflects the new value immediately.

**c) `_active_listeners` is shared by two different L4 modules, not one.**
Both `infra_stream.py` (infrastructure streams) and `stream_bridge.py`
(per-project streams) append Firebase listener handles to the same list,
and `stop_all_streams()` (in `infra_stream.py`) has to close all of them.
The plan's "locks live in state.py" rule doesn't explicitly mention this
list, but it's exactly the same category of problem — I moved it into
`state.py` so both modules import the same object. The original code also
did `_active_listeners = []` to clear it, which — once this is a shared
imported object — would only rebind the *local* name in whichever module
ran that line, silently orphaning the list for the other module. Changed to
`_active_listeners.clear()` (in-place mutation, not rebinding). Verified:
appended listeners from both modules, called `stop_all_streams()` from
`infra_stream`, and confirmed `stream_bridge._active_listeners` sees the
same cleared list.

## 4. Verification performed

- `ast.parse()` on every generated file (syntax-valid).
- `pyflakes` on every module — zero undefined-name / unused-import warnings
  after fixes (a handful of real missing imports were caught and fixed this
  way, e.g. `inventory_path` and `_collect_recursive_uuids` in `sync_ops.py`).
- Actual `import core` / `import sync_engine` smoke test (with `watchdog`
  and `psutil` installed) — imports cleanly, no circular imports.
- Confirmed `LIVE_STATE`, `PROJECT_SYNC_STATE`, and `_active_listeners` are
  the *same object* (`is`) across every module that imports them, and that
  mutations in one module are visible through every other module's import,
  exactly matching single-file behavior.
- Parsed `gui.py`, `threads.py`, `main.py`, `initiator.py` and confirmed
  every `core.X` attribute they reference exists on the new facade.

## 5. Layout

```
sync_engine/
├── config.py          (31 lines)   L0
├── utils.py            (45 lines)  L0
├── state.py            (172 lines) L1
├── firebase_client.py  (139 lines) L1
├── drive_client.py     (218 lines) L1
├── inventory.py         (162 lines) L2
├── journal.py           (88 lines)  L2
├── transfer.py          (52 lines)  L2
├── sync_ops.py          (290 lines) L3
├── apply_ops.py         (462 lines) L3
├── replay.py            (67 lines)  L3
├── watcher.py            (196 lines) L4
├── infra_stream.py       (236 lines) L4
├── stream_bridge.py      (148 lines) L4
├── reconciliation.py     (177 lines) L4
├── janitor.py             (185 lines) L4
└── __init__.py            (87 lines) facade

core.py  (top-level shim, ~25 lines) — kept for zero-risk migration
```

`apply_ops.py` (462 lines) is the one module noticeably over the plan's
"~300 lines" target — it owns the receiver-side download pipeline plus
corruption quarantine/retry logic, which is genuinely the densest part of
the original file. Splitting it further (e.g. quarantine/retry into its own
module) is a reasonable follow-up if you want every file under 300 lines,
but I left it as one module since the plan's own table groups all of it
under "Apply Handlers" and it's one cohesive unit of receiver-side logic.

## 6. Not touched

`client_secrets.json`, `serviceAccountKey.json`, and `token.json` were
copied over unchanged (they're credentials, not code — worth keeping out of
version control / any place they might get shared more broadly than
intended). `gui.py`, `threads.py`, `main.py`, `initiator.py`,
`debug_logger.py`, `rect.py`, `setup.py`, `scl_handlers/` are byte-for-byte
copies of your originals — none of them needed to change.

See also: [README.md](docs/diagrams/visual-master/parts/README.md)
