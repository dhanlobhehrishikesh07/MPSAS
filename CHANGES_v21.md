# MPSAS v21 — Command Centre: fixed missing buttons (layout overflow), shorter labels

## Guarantee (unchanged from v17-v20, still holds)
No sync_engine changes. No changes to any scl_handlers/ or icl_handlers/
*.py execute() logic, and no changes to system_actions.py's ACTIONS keys,
levels, paths, or destructive flags -- this pass only touches (a) the
`label` string on each action, (b) a new `group` hint used purely for
GUI layout, and (c) the button-drawing code in gui.py. Nothing about
what each button *does* changed.

## The bug
v20 registered all 8 actions correctly (verified in v20 by directly
loading system_actions.ACTIONS -- all 8 keys were present with the
right level/path/destructive values). The actual defect was in gui.py's
Command Centre button row:

```python
crow = tk.Frame(cmds, bg=BG2); crow.pack(fill="x", padx=14, pady=12)
for action, meta in ACTIONS.items():
    _btn(crow, meta["label"], ...).pack(side="left", padx=4, pady=4)
```

Every button was packed left-to-right into a single row with no wrap.
Tkinter's `pack(side="left")` does not auto-wrap to a new line the way
CSS flex-wrap does -- once the combined button width exceeded the
visible frame width, the overflow buttons were pushed outside the
visible area instead of dropping to a second row. With v20's longer
labels (e.g. "Force Shutdown (Layer 3 → Layer 2 → Layer 1)") this
pushed the row well past a typical window width, so only the first
handful of buttons were actually visible -- matching exactly what was
reported ("expected 8 button but now less button in GUI window").

## The fix

### 1. system_actions.py — shorter labels, consistent convention
All labels now follow one pattern: `Layer N · Start/Stop` for the five
single-layer toggles, plain `Force Startup` / `Force Restart` /
`Force Shutdown` for the three cascades. Meaning is unchanged (see
CHANGES_v20.md for what each action does) -- only the display string
got shorter, so the button row actually fits:

| Action                      | Label                    |
|-------------------------------|---------------------------|
| `start_server_room`           | Layer 2 · Start           |
| `start_server_instance`       | Layer 3 · Start           |
| `shutdown_server_instance`    | Layer 3 · Stop            |
| `shutdown_server`             | Layer 2 · Stop            |
| `shutdown_layer1`             | Layer 1 · Stop (Remote)   |
| `force_startup`               | Force Startup             |
| `force_restart_server`        | Force Restart             |
| `force_shutdown`              | Force Shutdown            |

Also added a `"group"` key to each ACTIONS entry (`"layer"` for the
five toggles, `"cascade"` for the three force actions) -- a pure
layout hint gui.py reads, with no effect on dispatch/validation
anywhere else (initiator.py, icl_loader.py, command_center.py all
still only ever look at `level`/`path`/`destructive`).

### 2. gui.py — two labeled rows instead of one unbounded row
Replaced the single `crow` frame with two rows under small section
labels, "Layer controls" and "Cascades":

- **Row 1 (Layer controls):** the five single-layer toggles, in layer
  order (2 start, 3 start, 3 stop, 2 stop, 1 stop) -- exactly the "5
  options" from the original spec.
- **Row 2 (Cascades):** Force Startup, Force Restart, Force Shutdown.

Each button's `group` value (from ACTIONS) decides which row it's
packed into; dict iteration order is preserved within each row, so the
order above is guaranteed, not incidental. This grouping also makes the
button set easier to scan -- single-layer actions vs. multi-layer
cascades were always conceptually different (per the original ask), now
they're visually different too.

This still isn't a fully responsive flex-wrap -- on a genuinely narrow
window (well under typical desktop width) row 2 alone could still
overflow, since 8 buttons across 2 rows (5 + 3) is comfortably short
enough for any normal window but isn't bulletproof at arbitrary sizes.
Flagged, not silently ignored: if the app is ever run at a fixed small
width, a proper flow-layout helper (wrap to a 3rd row automatically)
would be the next step -- not built here since gui.py already opens
`zoomed` (maximized) by default per CHANGES_v18, which comfortably fits
both rows.

## Verification performed
- `system_actions.ACTIONS` loaded directly and printed: confirmed all 8
  keys present, correct `group` values, correct label strings.
- `py_compile` on gui.py and system_actions.py: clean.
- No other file reads `meta["label"]` or the button layout code besides
  gui.py's Command Centre tab (grepped for `ACTIONS.items()` and
  `meta["label"]` — single call site, already covered above).

## Not touched
Everything from CHANGES_v20.md's "Not touched" list, plus: no
scl_handlers/*.py or icl_handlers/*.py execute() bodies changed in this
pass, no action keys/levels/paths/destructive flags changed, no
initiator.py / icl_loader.py / command_center.py changes.
