# CHANGES_v24.md

## Bug 1 (real): remote "Layer 3 · Start" left the server unregistered

`icl_handlers/start_server_instance.py` and `icl_handlers/restart_server_instance.py`
only called `thread_manager.start(name)` + `core.mark_online(name)`. The local
Start button (`gui/app.py::_start()`) does two more steps first:
`core.ensure_dirs()` and `core.register_server(name)` — the call that writes
`Registered_Server_Locations/{name}` to Firebase and creates the `Server/`
working directory.

Effect before this fix: clicking "Layer 3 · Start" from Command Centre (or
any remote/manual trigger of the same action) genuinely started the core
sync engine and flipped the L3 LED green, but the device was never actually
registered — no `Registered_Server_Locations` entry, no `Server/` folder,
nothing for the Servers tab / project discovery to recognize.

Fix: both handlers now call `core.ensure_dirs()` + `core.register_server(name)`
before `thread_manager.start(name)`, matching the local flow exactly.

## Bug 2 (cosmetic dead code): fake "uniform row heights" line

`gui/widgets.py::make_table_view()` had:
```python
view.setUniformRowHeights = getattr(view, "setUniformRowHeights", None)
```
This is a no-op — it assigns an instance attribute rather than calling
anything, and `setUniformRowHeights` isn't even a `QTableView` method (it's
`QTreeView`/`QListView`-only), so `getattr` always returned `None`. Nothing
was ever enabled by this line. Removed it; the actual fixed-row-height
optimization for `QTableView` is `verticalHeader().setDefaultSectionSize(24)`,
already set two lines above it.

## Command Centre lag — investigated, not a new bug

Read through `gui/tabs/command_centre.py` and `gui/models.py` end to end.
The v23.1–v23.3 fixes (diffing `DeviceTableModel`, background-threaded
Firebase `.listen()` attach/detach, per-row `update_device_row()` patches
instead of full rebuilds, delegate-painted LEDs) are all genuinely in place
and correct — a routine telemetry tick only emits `dataChanged` for the one
row that changed, not the whole table. If lag is still observed, check
whether the running instance is actually this build (fully quit any old
`main.py`/`initiator.py` processes before relaunching) rather than an older
cached process.
