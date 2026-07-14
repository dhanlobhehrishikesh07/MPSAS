# CHANGES_v24.md

Two fixes, both scoped strictly to orchestration code. **Nothing in
`sync_engine/*` or `core.py`'s internals was touched.** No new threads,
no new polling loops/timers — both fixes reuse polling ticks and thread
bootstraps that already existed in v23.

---

## Fix 1 — Remote "Layer 3 · Start/Stop/Restart" now do exactly what the
## local GUI buttons do (telemetry-dot-stuck-off bug)

**Root cause:** the local Start Server button ran four calls —
`core.ensure_dirs()` → `core.register_server()` → `core.mark_online()` →
`thread_manager.start()` — but the Command Centre's remote Layer 3 Start
only ever called bare `thread_manager.start()`. The sync engine genuinely
started in both cases, but `Online_Servers_Activated/{device}` (the node
every telemetry/dashboard read depends on) was only ever written by
`mark_online()`, so a remote start looked "off" forever. Stop had the
mirror gap with `mark_offline()`.

**Fix:** `threads.py`'s `ServerThreadManager` gains two new public
methods:

```python
def full_start(self, server_name: str):
    core.ensure_dirs()
    core.register_server(server_name)
    core.mark_online(server_name)
    self.start(server_name)

def full_stop(self):
    name = self.server_name
    self.stop()
    if name:
        core.mark_offline(name)
```

Every caller now goes through these instead of hand-rolling the sequence:

| Caller | Before | After |
|---|---|---|
| `gui.py` `_start()` | 4 calls inline | `tm.thread_manager.full_start(name)` |
| `gui.py` `_stop()` | `stop()` + `mark_offline()` inline | `tm.thread_manager.full_stop()` |
| `icl_handlers/start_server_instance.py` | `thread_manager.start(name)` | `thread_manager.full_start(name)` |
| `icl_handlers/shutdown_server_instance.py` | `thread_manager.stop()` | `thread_manager.full_stop()` |
| `icl_handlers/restart_server_instance.py` | `stop()`/`start()` | `full_stop()`/`full_start()` |

There is now exactly one implementation of "the complete startup/shutdown
sequence" in the whole codebase, called from five places, instead of two
hand-written copies that could silently diverge.

**Boundary/perf check:**
- `full_start`/`full_stop` live on `ServerThreadManager` — the one object
  both `gui.py` and `icl_handlers/*` are already allowed to call into.
  `icl_handlers/*` still never import `core`/`sync_engine` directly.
- `core.ensure_dirs/register_server/mark_online/mark_offline` are plain
  synchronous facade calls (see `core.py`'s docstring — re-exports of
  `sync_engine/infra_stream.py`) — not new threads. They now just run on
  the thread that was already going to call `start()`/`stop()` (Tk main
  thread locally, `icl_loader`'s existing per-command thread remotely).
- **Zero new `threading.Thread`, zero new `.listen()`, zero new
  `self.after()` loops.** `sync_engine/*` and the worker-thread loops in
  `threads.py` (`_loop_janitor`, `_loop_project_discovery`,
  `_start_project_threads`) are byte-for-byte unchanged.

**Bonus — buttons now reflect remote-triggered state changes:**
`gui.py`'s `_poll_status()` (already running every 2s for tab-gating) now
also compares `thread_manager.is_running()` against the cached
`self._running` flag and syncs the Start/Stop button states + status
label from it. Previously `self._running` was only ever set inside the
local click handlers, so a remote start/stop left the buttons showing
stale state. This rides the existing 2s tick — no new timer.

---

## Fix 2 — Command Centre device checklist no longer resets mid-session
## (the "command went to the wrong device" bug)

**Root cause:** `_cc_apply_device_list()` rebuilt every checkbox row from
scratch with `tk.IntVar(value=0)` — always unchecked — on every rebuild.
`_cc_apply_bridge_state()` triggers that rebuild automatically whenever
the device set looks different from last poll, and killing/relaunching a
device's process (e.g. as a result of a shutdown/restart command) makes
its telemetry blip in and out of Layer 1's snapshot for a tick or two —
tripping several rebuilds in under a second, each one silently clearing
whatever was checked. No default self-selection existed either — the
"(this device)" label was cosmetic only.

**Fix, three parts, all in `gui.py`:**

1. **Persist selection across rebuilds.** `_cc_apply_device_list()` now
   captures `checked_before = {d for d, v in self._cc_vars.items() if
   v.get() == 1}` before wiping, and restores it (or defaults to checked
   for this device, on its first-ever appearance this session) instead of
   forcing every row back to unchecked.

2. **Debounce the auto-rebuild.** `_cc_apply_bridge_state()` no longer
   rebuilds on the first sighting of a device-set mismatch — it now
   requires the same new device set to appear on two consecutive polls
   (~1.5s apart, the existing `_CC_POLL_INTERVAL_MS` tick — no new timer)
   before treating it as a real, confirmed change. A one-tick blip from a
   process restart no longer triggers a rebuild at all.

3. **Safe default.** A device's very first appearance in the checklist,
   if it's this machine, is checked by default — self-targeting is now
   the safe out-of-the-box state instead of an empty checklist that
   happens to leave whatever sorts first alphabetically checked.

**Boundary/perf check:** pure bookkeeping (a few sets/counters) inside
existing Tk-main-thread callbacks. No new thread, no new `.after()` loop,
no touch to `command_center.py`'s send path, `cc_bridge.py`, or
`initiator.py`'s IPC bridge.

---

## Files changed
- `threads.py` — `full_start()` / `full_stop()` added
- `icl_handlers/start_server_instance.py` — uses `full_start()`
- `icl_handlers/shutdown_server_instance.py` — uses `full_stop()`
- `icl_handlers/restart_server_instance.py` — uses `full_stop()`/`full_start()`
- `gui.py` — `_start()`/`_stop()` use the shared methods; `_poll_status()`
  reconciles button state; `_cc_apply_device_list()` +
  `_cc_apply_bridge_state()` carry the checkbox fix; version strings
  bumped to v24

## Files NOT touched
`sync_engine/*` (all of it), `core.py`, `command_center.py`,
`cc_bridge.py`, `icl_loader.py`, `initiator.py`, `system_actions.py`,
`scl_handlers/*` — the sha256sum-stable set from `CHANGES_v23.md` is
unchanged by this release.
