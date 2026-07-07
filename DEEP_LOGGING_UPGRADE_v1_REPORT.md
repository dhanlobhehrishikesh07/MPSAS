# MPSAS — Modularized + Deep Logging, v1 (build lineage: v7 → v8)

This package is what you've been calling "v8" — the modularized codebase
with logging now added to **every** file, not just `sync_engine/`. We're
naming the release **v1 of the modularized-and-deep-logging line** going
forward, since that's the naming you want to use from here on.

## 1. What was checked first

Before touching anything, I re-verified the claim in
`LOGGING_UPGRADE_L3-L4.md` that all 16 `sync_engine/` files (L0–L4) already
had logging density exceeding their function count. Re-derived independently
with `ast`:

| Module | Functions | Log calls |
|---|---|---|
| config.py | 0 | 10 |
| utils.py | 4 | 11 |
| state.py | 12 | 23 |
| firebase_client.py | 11 | 38 |
| drive_client.py | 4 | 47 |
| inventory.py | 14 | 29 |
| journal.py | 7 | 12 |
| transfer.py | 4 | 6 |
| sync_ops.py | 7 | 32 |
| apply_ops.py | 11 | 44 |
| replay.py | 2 | 7 |
| watcher.py | 11 | 22 |
| infra_stream.py | 15 | 25 |
| stream_bridge.py | 7 | 13 |
| reconciliation.py | 4 | 9 |
| janitor.py | 3 | 23 |

**Confirmed accurate — no changes made inside `sync_engine/`.** (Counts
differ from the prior report by 1–2 in a few files because that count
included `log.section()` calls; the numbers above are pure
`debug/info/warning/error/critical` calls. Same conclusion either way.)

## 2. What was actually missing

Everything **outside** `sync_engine/` — the files the dev guide calls the
"facade + application layer" (`core.py`, `main.py`, `threads.py`, `gui.py`,
`initiator.py`, `setup.py`, `rect.py`, `scl_handlers/*.py`) — had little or
no structured logging. Some used bare `print()`, some had partial coverage,
one (`core.py`) had none at all. This pass brings all of them up to the
same convention used in `sync_engine/`: `import debug_logger as log`,
`[Module:Action]` tags, `log.debug` at entry/decision points, `log.info` at
state changes, `log.warning`/`log.error(..., exc_info=True)` on failure
paths.

| File | Functions | Log calls (before → after) |
|---|---|---|
| core.py | 1 | 0 → 4 |
| main.py | 0 (script) | 8 → 8 (already complete, untouched) |
| threads.py | 8 | 15 → 17 |
| rect.py | 5 | 0 → 8 |
| initiator.py | 5 | 0 → 32 |
| setup.py | 3 | 0 → 11 |
| scl_handlers/start_server.py | 1 | 0 → 7 |
| scl_handlers/shutdown_server.py | 1 | 0 → 7 |
| gui.py | 52 | 16 → 72 |

`main.py` was already fully logged from its own prior pass — verified, left
as-is.

## 3. Real bugs found and fixed (not just logging gaps)

While reading every file line-by-line to place logs correctly, three actual
defects turned up. All three are fixed; **no other logic was changed**.

1. **`gui.py` — duplicate `_on_firebase_update` method.** The class defined
   this method twice back-to-back. Python silently keeps only the second
   definition, so the first (a partial stub calling only `_dash_refresh()`)
   was dead code — but it made the file confusing to read and risked someone
   editing the wrong copy later. Removed the dead stub; the real method
   (which also refreshes the server list, project list, and sync tab) is
   unchanged in behavior.

2. **`gui.py` — `_do_gdrive_auth()`: `NameError` on the error path.** The
   `except Exception as e:` block scheduled `self.after(0, lambda:
   messagebox.showerror("Google Drive", str(e)))`. Python deletes the name
   `e` when the `except` block exits, but the lambda runs later (via
   `self.after`), so referencing `e` inside it raised `NameError` instead of
   showing the real OAuth error — the failure message was silently swallowed
   and replaced by an unrelated crash. Fixed by binding it as a default
   argument (`lambda err=e: ...`), which captures the value immediately.

3. **`gui.py` — `_load_journal()`: identical `NameError` bug** in its
   `_fetch()` inner function's error handler. Same fix applied.

A fourth spot, `_bg_firebase_init()`, called `core.init_firebase()` with no
`try/except` at all — an exception there would kill that daemon thread
silently, leaving the GUI's Firebase status stuck on "—" forever with zero
trace. Wrapped it in `try/except` with a log line, matching how every other
entry point in the app already handles this.

`_do_force_replay()`'s background `_replay()` closure was also missing a
`try/except` — same class of silent-failure gap. Added error handling +
logging there too, consistent with the fix above.

## 4. Verification performed

- `ast.parse()` on all 26 `.py` files in the package — **0 syntax errors**.
- `py_compile.compile()` on every edited file — all compiled cleanly.
- `pyflakes` on the full tree — same **3 pre-existing warnings** as the last
  audit (unused `attempt_t0` in `drive_client.py`, unused `rtdb` import in
  `firebase_client.py`, unused `global _watchers` in `watcher.py`), **none
  introduced by this pass**. The duplicate-method and both `NameError`
  warnings pyflakes was flagging in `gui.py` are now gone, confirming the
  fixes took.
- `import core` smoke test — facade loads and forwards attributes correctly.
- `tkinter` isn't available in this sandbox, so `gui.App` couldn't be
  instantiated live here; it's syntax- and import-clean, and every edit was
  a straight logging addition or a scoped bug fix around existing lines —
  nothing touching widget layout or Tkinter calls.

## 5. Result

Every `.py` file in the package — `sync_engine/`'s 16 files and the 9
application-layer files — now has logging density at or above its function
count, in one consistent convention throughout. Three real latent bugs
(two silent-failure `NameError`s, one dead duplicate method, two unguarded
exception paths) were fixed along the way, with the reasoning for each left
as a comment in the code so future edits don't reintroduce them.
