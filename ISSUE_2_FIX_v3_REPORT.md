# Issue 2 Fix — v3 Implementation Report

**"One shared clipboard for every table" Journal race — implemented per
`Issue2_Fix_Developer_Manual.docx`, mapped onto the 5-layer `sync_engine`
package described in `sync_engine_developer_guide.docx`. Companion to
`ISSUE_1_FIX_v2_REPORT.md` (Transfer race) — this is the v3 build.**

All four surgeries from the manual are implemented, layer by layer, with
the golden rules from the developer guide preserved (shared state stays in
`state.py`, mutated in place, never reassigned; `apply_ops.py` and
`sync_ops.py` still never call each other; third-party SDKs still
lazy-imported; nothing from the Issue 1 fix — ready-events, rev-guarded
Transfer merges, sharded Transfer workers — was touched or regressed).

## Files touched (and only these)

| File | Layer | What changed |
|---|---|---|
| `sync_engine/state.py` | L1 | Added `_journal_last_applied` (Surgery 1 per-uuid gate), `_journal_pending` + `get_safe_prune_floor()` (Surgery 3 safe floor), `_folder_ready_events` (Surgery 4b folder-ready gate). |
| `sync_engine/journal.py` | L2 | `get_checkpoint`/`set_checkpoint` kept intact but re-scoped to "resume bookmark" only; added `safe_checkpoint_path()` + `publish_safe_checkpoint()` writing to a second Firebase node. |
| `sync_engine/replay.py` | L3 | `replay_journal` switched from the global-scalar filter to the per-uuid gate from `state.py`; checkpoint now only trims the coarse fetch range. |
| `sync_engine/apply_ops.py` | L3 | `_apply_create_file`'s secondary duplicate-guard switched from `get_checkpoint` to `get_last_applied_gsid`; added a bounded wait on the parent folder's ready-event (Surgery 4b) before building the ghost shell. |
| `sync_engine/stream_bridge.py` | L4 | `_process_journal_logic` owns the primary Surgery 1 fix; `_on_journal_event` now calls `mark_journal_seen` before routing; Journal events route through a new sharded queue pool (`_journal_queues`, same size as the Issue 1 Transfer pool) plus one dedicated `_folder_queue`/`_folder_worker` for `CREATE_FOLDER`. |
| `sync_engine/janitor.py` | L4 | `_prune_journal` now publishes this device's safe floor and reads every device's `checkpoints_safe/` node instead of the live `checkpoints/` scalar; missing publishers block the whole cycle instead of being excluded from the `min()`. |

No other file was touched. `core.py`, `sync_engine/__init__.py`, `gui.py`,
`threads.py`, `main.py`, `initiator.py`, `scl_handlers/`, `watcher.py`,
`infra_stream.py`, `reconciliation.py`, `inventory.py`, `transfer.py`,
`sync_ops.py`, `drive_client.py`, `firebase_client.py`, `config.py`,
`utils.py`, `rect.py` are byte-for-byte identical to v2. No new public
functions were exposed through the `core.py`/`sync_engine/__init__.py`
facade — every addition here is an internal helper, per the developer
guide's "keep the public surface small and intentional" rule.

## Surgery 1 — per-uuid Journal gate (live stream path)

`_process_journal_logic` no longer compares an incoming entry's gsid
against `journal.get_checkpoint(project)` — one scalar shared by every
file in the project. It now compares against
`state.get_last_applied_gsid(file_uuid)`: that file's own history, and
only that file's history. A fast, unrelated file finishing first can no
longer push a shared value forward and cause a slower file's genuinely-new
entry to be silently dropped. `CREATE_FOLDER` entries are gated on a
`"CREATE_FOLDER:{uuid}"` key so a folder and a file that happen to share a
uuid can never collide in the same per-uuid history.

## Surgery 2 — closing the same gap in bootstrap replay and the secondary apply gate

The identical flawed comparison was also running in `replay.py`'s
reconnect filter and `apply_ops.py`'s `_apply_create_file` secondary
guard — found by auditing for the same bug shape after Surgery 1. Both now
use the same per-uuid gate. `replay.py` still reads the scalar checkpoint,
but only to trim which entries are worth re-fetching at all; it is no
longer the reason any individual entry is skipped. Without this surgery, a
device that restarted would lose its in-memory per-uuid map and could
permanently re-miss the same "late" entries a second time.

## Surgery 3 — Janitor prune safety: a provably-safe floor instead of a racing scalar

The highest-severity fix in the manual. `_prune_journal` used to trust the
live checkpoint scalar as proof that "every device has applied everything
below this gsid" — an assumption Surgery 1 makes explicitly false on
purpose. It now reads a second, separate Firebase node
(`checkpoints_safe/{device}`) that is never higher than the smallest gsid
this device has seen-but-not-confirmed-applied
(`state.get_safe_prune_floor`). A device that hasn't published a safe
floor yet blocks the entire prune cycle
(`[Janitor:PruneBlocked]`) rather than being silently excluded from the
`min()` — which would have reintroduced the exact premature-deletion risk
this surgery exists to close.

## Surgery 4 (optional, throughput) + 4b — shared shard-pool consolidation

Journal events, previously processed one at a time on the Firebase
callback thread, now route through a sharded queue pool sized identically
to the Issue 1 Transfer pool (`hash(file_uuid) % TRANSFER_QUEUE_WORKERS`,
no new hardcoded constant), so one file's Transfer-merge and Journal-apply
land on the same worker/queue. `CREATE_FOLDER` entries go to their own
dedicated single-threaded queue instead of the sharded pool — sharding by
file_uuid would otherwise let a file's `CREATE` and its parent folder's
`CREATE_FOLDER` land on different shards and race. `apply_ops.py`'s
file-CREATE path waits (bounded, `RETRY_WAIT_SECONDS`) on the parent's
folder-ready event only when the parent genuinely isn't in local inventory
yet, so the common case (folder already exists) pays no cost.

## New logging tags

Per Section 7 of the manual, four new, individually-greppable tags replace
the single generic `[Journal]` line for these outcomes:
`[Journal:SelfEcho]`, `[Journal:Duplicate]`, `[Journal:ReorderRecovered]`,
`[Janitor:PruneBlocked]`. `[Journal]`/`[Apply]`/`[Replay]` remain for
write/apply/error paths unrelated to the skip-or-apply decision itself.

## Impact on the five metrics

| Metric | Surgeries 1 + 2 | Surgery 3 | Surgery 4 (optional) |
|---|---|---|---|
| Success rate | Removes the false-skip class of missed files outright, on both the live path and reconnect. | Prevents a false-skip from ever becoming permanent data loss. | No change — correctness already solved by 1–3. |
| Accuracy | A file's applied state depends only on its own gsid history. | Prune floor is provably safe, never optimistic. | Unaffected. |
| Stability | No more silent, unexplained "missing file" reports post-burst. | Converts a silent failure mode into a logged, conservative no-op. | More threads to reason about, mitigated by reusing the existing sharded-pool pattern + `PROJECT_SYNC_LOCK`. |
| Files/hour | No cost — a comparison-key change, not a wait/delay/retry. | Negligible — periodic out-of-band publish. | Should improve under bursts by removing duplicate coordination machinery. |
| Transfer rate | Untouched — lives entirely in Journal decision logic. | Untouched. | Files' Transfer-merge and Journal-apply become naturally serialized on one worker — can only help, not hurt. |

## Verification note

Per this environment's constraints, this fix was implemented and
statically checked (`py_compile` across every touched and untouched file,
plus a `pyflakes` pass on the six touched modules — both clean) but was
**not executed**, per your instruction not to run the project here. Before
this build is treated as production-ready, run the same build &
verification order the manual specifies in Section 9:

1. Surgery 1 alone — re-run the burst test; confirm previously-missed
   files now show `[Journal:ReorderRecovered]` instead of a false skip.
2. Surgery 2 on top — kill a device mid-burst and restart it; confirm
   reconnect no longer re-misses the same entries a second time.
3. Surgery 3 — stall one file's apply during a burst, force a Janitor
   cycle, confirm the entry is NOT deleted and `[Janitor:PruneBlocked]`
   appears.
4. Re-run the full baseline and burst sessions; compare success rate,
   accuracy, files/hour, and transfer rate against the existing figures
   (including the ones the Issue 1 manual established).
5. Only if burst-clearing time is still a problem after 1–3, re-measure
   files/hour specifically for Surgery 4, watching for any
   folder-before-file ordering regressions.
