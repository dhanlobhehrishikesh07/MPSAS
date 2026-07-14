# MPSAS v23 — changelog

Fixes the two problems described in `MPSAS_Command_Centre_Fix_Guide.md`:
v22 is slower than v3 (~11,000 files/hr baseline regressed), and
occasionally wrong (a stale "pending" command gets re-run after a
Firebase stream reconnect). Both are fixed the same way: **control-plane
work (Command Centre) no longer runs inside the data-plane process
(main.py's sync engine)**.

`sync_engine/*`, `core.py`, and `threads.py` are **byte-identical to
v22** (and therefore to v3) — verified with `sha256sum`, not just
`diff -rq`. Nothing in this release touches file-transfer logic in any
way, at any layer.

## 1. Command Centre listeners moved out of main.py's process

**Before:** main.py (Layer 2/3 — the same OS process, same GIL, as the
sync_engine worker threads) opened its own Firebase listeners for every
monitored device's telemetry, `current_task`, and `gui_control` nodes,
plus one root listener — up to `3N+1` live listener threads while the
Command Centre tab was open. More live threads sharing one process's
GIL means more handoffs, which steals CPU slices from the workers
actually hashing/queuing/transferring files.

**After:** those listeners live in `initiator.py` (Layer 1 — its own OS
process, its own GIL, entirely separate from main.py). Two root
listeners total (`/System_Telemetry`, `/System_Commands`), collapsed
from the old per-device model — `event.path` tells Layer 1 which
device changed. Layer 1 keeps an in-memory snapshot and serves it to
main.py over a new, cheap, localhost-only socket (`cc_bridge.py`,
`multiprocessing.connection`, never leaves the machine).

main.py polls that snapshot every ~1.5s while the Command Centre tab is
visible — same cadence the old freshness-poll already used, so nothing
about the UI's felt responsiveness changes. **main.py now opens ZERO
Firebase listeners for Command Centre display data.** The only Firebase
listener left anywhere in main.py's process is `icl_loader`'s single
`gui_control` listener for this device, which has to stay there because
it calls `thread_manager` directly (an unavoidable in-process hook,
unrelated to Command Centre display).

Expected result: thread count inside main.py's process drops from
`3N+2` back to `2` (icl_loader + the sync engine's own worker threads)
with the Command Centre tab open on N monitored devices. Files/hour
should return to the v3 baseline. See §5 of the fix guide for the exact
before/after measurement steps (`threading.enumerate()` or `py-spy dump`).

Files touched: `initiator.py`, `gui.py`. New file: `cc_bridge.py`.

## 2. Idempotent commands — fixes the reconnect-replay bug

**Before:** a Firebase SSE stream re-evaluates the whole subscribed
node on every reconnect (normal behavior, not a Firebase bug). If a
command was ever left at `status: "pending"` — a crashed handler, the
listener not being up yet when it was sent, anything — the next
reconnect made the listener treat it as brand-new and re-run it.

**After:** every command write (`command_center.send_command()`) now
carries a unique `cmd_id` and an `issued_at` timestamp. Both
`icl_loader.py` and `initiator.py`'s `process_command()` remember the
last `cmd_id` they actually acted on per device and silently ignore a
repeat of that same id — a reconnect replay becomes a safe no-op
instead of a re-execution. A `pending` command older than 60s with no
matching in-flight processing is additionally marked `failed` with
`"Stale command, ignored on reconnect."` rather than being run. Same
idea as a Stripe idempotency key or a Kafka consumer offset.

Files touched: `command_center.py`, `icl_loader.py`, `initiator.py`.

## Verification

1. **Throughput:** run v23 as-is, Command Centre tab open, N ≥ 5
   simulated devices in `/System_Telemetry`. Thread count inside
   main.py's process should be 2, not `3N+2`. Files/hour should be back
   at the v3 baseline.
2. **Reconnect / idempotency:** manually write a `gui_control` node with
   `status: "pending"` and an old `issued_at` (or no `cmd_id` at all),
   then force a stream reconnect. Confirm the command is logged as
   ignored/stale rather than executed, and that a *new* command with a
   fresh `cmd_id` still runs normally.
3. **Regression:** Command Centre still shows live device state, the
   layer dots and Command Log update the same as before, and every
   button still works end-to-end. Visible behavior is unchanged — only
   where the listeners physically live, and how replays are handled.
4. **Invariant:** `sha256sum -c` against v22's `sync_engine/*`,
   `core.py`, `threads.py` — must match exactly.

## What did NOT change

`sync_engine/*`, `core.py`, `threads.py`, and every Command Centre
button/label/behavior visible to the user. This release is purely
*where the Command Centre plumbing lives* and *how replayed commands
are handled* — see `MPSAS_Command_Centre_Fix_Guide.md` for the full
design rationale.
