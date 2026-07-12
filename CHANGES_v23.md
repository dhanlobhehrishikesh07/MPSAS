# CHANGES_v23.md — GUI rewritten on PySide6 (Qt)

## The problem

v22 was freezing on tab switches and whenever Command Centre refreshed.
Root cause, found by reading the actual v22 code, not guessed:

1. `_refresh_transfer_list()` (Sync tab) and the Servers/Projects tables
   did `tree.delete()` on every row, then `tree.insert()` one at a time,
   synchronously on the Tk main thread, every single time the (already
   throttled-to-0.5s) Firebase stream callback fired. At ~11,000 files/hr
   the live transfer list can hold thousands of rows — tearing that down
   and rebuilding it, one Tk round-trip per row, is what froze the window.
2. Command Centre's `_cc_apply_device_list()` destroyed and rebuilt every
   device row — a checkbox, three `tk.Canvas` ovals, and three
   `tk.Label`s, all real widgets — on every telemetry refresh, including
   the root-level "any device changed" listener.
3. `ttk.Treeview` itself has no virtualization: it always costs O(rows)
   real widget calls. That's a ceiling no amount of Python-side cleverness
   fixes — the widget just wasn't built for thousands of live rows.

## The fix

Full GUI rewrite on **PySide6 (Qt)**, replacing the single `gui.py` with
a `gui/` package. Two changes make this fast:

- **Model/view tables instead of Treeview.** `QTableView` never creates a
  widget per cell — it asks a model for data and paints only the rows
  currently scrolled into view. Rendering cost stops scaling with total
  row count.
- **Diffing model updates instead of clear+reinsert.** `ListTableModel.
  replace_rows()` (`gui/models.py`) compares the new row keys to the old
  ones: if the same rows are still present (the overwhelming majority of
  refreshes — values changed, nothing added/removed), it patches cell
  values in place and lets Qt repaint just those cells. A full rebuild
  only happens when a row is genuinely added or removed. Command Centre's
  device list (`DeviceTableModel`) does the same, plus keeps selection
  (checked servers) stable across refreshes.
- Command Centre's LED status dots are now painted directly by a
  `QStyledItemDelegate` (`LedDotDelegate` in `gui/widgets.py`) — no
  widget is ever created for them, so the old "3 Canvas ovals per row,
  every refresh" cost is gone entirely.

Measured on a synthetic 4,000-row in-flight transfer backlog (representative
of an active 11k-files/hr burst): initial table build ~11ms, steady-state
refresh (values changing, same rows) ~12ms/tick, tab switch ~40ms. All
imperceptible to a person.

## What did NOT change

`sync_engine/` (all 16 modules — `apply_ops.py`, `transfer.py`,
`watcher.py`, `journal.py`, `infra_stream.py`, everything that actually
moves files), `core.py`, `threads.py`, `icl_loader.py`,
`command_center.py`, `system_actions.py`, `icl_handlers/`,
`scl_handlers/`, `initiator.py`, `debug_logger.py`, and `main.py` are all
byte-for-byte identical to v22. The GUI rewrite only replaces how the
existing, unmodified backend APIs get drawn on screen — sync throughput
is unaffected by construction, not just by testing.

The one integration point sync_engine has with the GUI —
`core.set_gui_root(root)` / `core.set_gui_callback(cb)`, called from
background sync threads as `_gui_root.after(0, _gui_callback)`
(`sync_engine/state.py`, unchanged) — is preserved via
`gui/bridge.py::TkCompatScheduler`, a small adapter that gives Qt a
thread-safe `.after(delay_ms, callback)` method with the exact same
calling convention Tkinter had. This was the only way to keep
`sync_engine/state.py` untouched while still moving the GUI to Qt.

## New package layout

```
gui/
├── __init__.py       ← from .app import main  (same public surface main.py expects)
├── app.py            ← App(QMainWindow): header, status bar, tab wiring, start/stop
├── theme.py           ← palette + QSS (direct port of the v22 dark HUD palette)
├── bridge.py           ← TkCompatScheduler (.after() bridge) + run_bg() helper
├── models.py            ← ListTableModel (diffing), DeviceTableModel (Command Centre)
├── widgets.py             ← panel/button factories, LedDotDelegate, ColoredTextDelegate
└── tabs/
    ├── dashboard.py        ← System Overview + Live Sync Activity
    ├── servers.py           ← Register device, Firebase key, Google Drive OAuth, server table
    ├── projects.py            ← Create project, project table, open folder, force replay
    ├── sync_tab.py              ← Active Transfers / Inventory / Journal (the freeze fix)
    ├── command_centre.py          ← Layer controls, device list, command log (the other freeze fix)
    └── debug_log.py                 ← Live console fed from the existing log_queue
```

`main.py` still does `from gui import main; main()`, unchanged — a
package with an `__init__.py` re-exporting `main` satisfies that import
identically to the old single-file module.

## New dependency

`PySide6` — added to `setup.py`'s `REQUIRED_PACKAGES` (auto-installed on
first launch, same mechanism as `firebase-admin`/`watchdog`/`psutil`
already used) and to `requirements.txt`.

## v23.1 patch — two real bugs found from live use

**1. Every button in the app was broken (`KeyError: False` and similar).**
Qt's `QPushButton.clicked` signal always passes a `checked: bool` argument
to whatever it's connected to. `widgets.button()`'s factory connected
`on_click` directly, so that `checked` value silently clobbered the
default argument in every `lambda a=action: self._send(a)`-style handler
across the app — not just Command Centre's layer buttons, all 22 use
sites, plus the header's Start/Stop buttons which weren't even going
through the factory. Fixed by wrapping `on_click` so Qt's bool is always
swallowed and the callback is invoked with zero arguments, matching what
every call site in this codebase already assumed. Verified by
simulating real Qt mouse clicks (`QtTest.QTest.mouseClick`, not just
calling the underlying Python methods directly the way the v23 smoke
test had) on all 30+ buttons in the app, including the exact repro
(select self device, click "Layer 3 · Start").

**2. Command Centre lag on tab switch — root cause, not polling.**
`_attach_listeners()` calls `db.reference(...).listen(...)` once per
device per node (up to 3N+1 times). Each of those opens a real SSE
network connection — it is not instant. This ran in a tight loop
directly on the GUI thread (inherited unchanged from v22), so opening
the Command Centre tab blocked the window until every one of those
connections finished handshaking, scaling with device count. This is
genuinely a *streaming* design already (Firebase realtime listeners, not
timer-based polling) — but a *blocking* one. Fixed by moving the
`.listen()` calls themselves to a background thread (same `run_bg()`
pattern used everywhere else in the app), with a generation counter so
a rapid tab-hide during an in-flight attach closes the new connections
instead of leaking them or attaching to a tab that's no longer visible.
The 650ms ambient blink and 5s staleness recheck were already pure local
repaints with zero network calls — confirmed by re-reading them, not
changed.


- Command Centre and Debug Log's confirm/error dialogs are native Qt
  dialogs (`QMessageBox`) instead of Tk's — same blocking behavior
  (a destructive-command confirmation still stops and waits for you to
  answer), different visual chrome.
- Log line coloring in Debug Log / Command Centre's Command Log now uses
  Qt's built-in `maximumBlockCount` ring buffer instead of manually
  counting and deleting text ranges — same cap (~500-5000 lines
  depending on panel), cheaper to maintain.
