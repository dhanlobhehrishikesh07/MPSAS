# MPSAS v25.3 — Dynamic Multi-Gate Throttling, Section 3 (Fleet Coordination Layer)

Implements **Section 3 only** of `MPSAS_Dynamic_MultiGate_Developer_Guide.docx`
("Fleet Coordination Layer"), on top of v25.2 (Sections 1-2). Section 4
(Integration, Testing & Rollout) is **not** implemented in this version.

## Scope

Per the guide's Table 0, Section 3 touches L1:

- `sync_engine/firebase_client.py` — one additive helper, `_fb_server_now_ms()`
  ("extends `_fb_transaction`" per Table 0 — see the JUDGMENT CALL in the
  new code's comment block for what that concretely means here). `_fb_transaction`
  itself is untouched; `fleet_client.try_lease()` uses it exactly as-is.
- `sync_engine/fleet_client.py` — **new file**. The shared token-bucket lease
  (guide 3.3), global cooldown broadcast (3.4), jitter-on-re-increase (3.5),
  and heartbeat/stale-lease reclaim (3.6).
- `sync_engine/calibration.py` — **one function body change**, not in
  Table 0's literal file list. `_fleet_cooldown_active()` (the always-False
  stub from v25.2) now calls `fleet_client.is_global_cooldown_active()`.
  This was explicitly pre-authorized by CHANGES_v25.2.md's own caution #1:
  *"Replace the stub body when Section 3 lands — don't add a second
  cooldown-check mechanism elsewhere; this is the one call site."* Doing
  this now, rather than leaving a second future PR to do it, avoids exactly
  the "second cooldown-check mechanism" that caution warns against. See
  "Places this release made an explicit, documented judgment call" below
  for why this stays behavior-neutral by default.
- `sync_engine/__init__.py` — additive export of the new names.
- `tests/test_fleet_section3.py` — **new**. Unit tests for the Fleet layer's
  logic (lease bounding, refill capping, jitter bounds, stale-lease reclaim
  race-safety, cooldown expiry) against an in-memory fake Firebase tree —
  no real network calls. 15/15 passing.
- `gui.py`, `VERSION` — version bump only.

`sync_engine/state.py`, `sync_engine/gate.py`, `sync_engine/config.py` —
**untouched this round**, matching Table 0 (Section 3 doesn't scope any of
these). `LOCAL_GATES` / `initialize_local_gates()` / the `Gate` class are
byte-for-byte what they were in v25.2.

## Zero behavior change by default — verified

Same guarantee as v25.1/v25.2, for the same reason: nothing in the shipped
app calls any of this release's new code by default.

- `fleet_client.py`'s functions (`try_lease`, `init_fleet_quota`,
  `apply_token_refill`, `write_global_cooldown`, `is_global_cooldown_active`,
  `compute_resume_delay`, `write_heartbeat`, `reclaim_stale_leases`) are
  **not called anywhere** in this release outside of their own unit tests.
  Section 4's `throttle_monitor.py` (which doesn't exist until Section 4)
  is the intended caller of all of them.
- `calibration._fleet_cooldown_active()` now has real logic instead of an
  unconditional `return False`, but its *default* behavior — called with no
  `project` argument, exactly as `run_startup_calibration()`'s only current
  caller (`state.initialize_local_gates()`, itself still uncalled by
  default) would call it — is **still `return False`**, identical to the
  v25.2 stub. The new Firebase-backed path only activates if a future
  caller explicitly passes `project=...`, which nothing does yet.
- `run_startup_calibration()` gained one new optional keyword argument
  (`project: str = None`) with a default that preserves its exact v25.2
  signature's effective behavior. `state.initialize_local_gates()` — still
  not called automatically by anything — still calls it with no arguments,
  so this is a no-op change for the only real call path that exists today.
- `python -m py_compile` clean across every changed/new file.
- Full-tree diff against v25.2: changes confined to `firebase_client.py`,
  `calibration.py`, `__init__.py` (+ new `fleet_client.py`, new
  `tests/test_fleet_section3.py`), plus the version-string bump in
  `gui.py`/`VERSION`. `config.py`, `state.py`, `gate.py` untouched this
  round — confirmed byte-identical to v25.2.
- `import sync_engine as core` smoke-checked: **0.08s**, zero network
  calls, `core.LOCAL_GATES == {}` (unchanged from v25.2).
- `tests/test_gate_section2.py` (Section 2's suite) re-run against this
  release: **still 9/9 passing** — confirms Section 3 didn't regress
  Section 2's AIMD math.
- `tests/test_fleet_section3.py`: **15/15 passing** — full grant when the
  pool covers the request, partial grant capped at the remaining pool,
  zero grant on an empty pool, per-device lease bookkeeping recorded on
  every grant, first-ever lease bootstraps correctly from
  `DEFAULT_QUOTA_TOKENS_MAX`, refill adds tokens capped at the max (both
  from a near-full and a low starting pool), cooldown reads active
  immediately after being written, cooldown correctly expires once the
  (fake) server clock passes it, cooldown reads inactive when never set,
  jittered resume delay always stays in `[base, base*1.3]`, stale leases
  fold their tokens back into the shared pool, fresh heartbeats are never
  reclaimed, and double-reclaiming an already-reclaimed stale lease credits
  the pool exactly once (the "idempotent, safe to race" property guide 3.6
  requires).

## Non-negotiable success criteria

Same as v25.1/v25.2 — trivially sustained, since no runtime transfer/
watcher code path changed and nothing new is wired into a live code path:

| Metric | Status after this release |
|---|---|
| Small-file burst throughput (9,000–11,000 files/hour) | Unchanged — same code path as v25.2 |
| Success rate (no retry/warning) | Unchanged |
| Accuracy (chunk hash verify pass) | Unchanged |
| Huge single-payload throughput | Unchanged |
| Behavior across mixed device specs | Unchanged (Fleet layer exists but nothing calls it) |

## Places this release made an explicit, documented judgment call

The guide's Section 3 text has real gaps, same pattern as Section 2. Each
is called out in-code (grep for "JUDGMENT CALL") and summarized here:

1. **`leases/<device_name>/` isn't in the guide's 3.2 schema diagram.**
   The guide's schema only shows a single shared `quota_tokens` scalar plus
   per-device `fleet_metrics` (throughput reporting). But 3.6 requires
   reclaiming a stale device's tokens back into the pool, which is
   impossible without knowing how many tokens that device is currently
   holding. Added `Fleet/<project>/leases/<device_name>/{tokens,
   last_heartbeat}` as the minimum additive bookkeeping needed to make 3.6
   concretely implementable. **Section 4 testing should confirm this
   doesn't conflict with anything else that later reads `Fleet/<project>/`.**
2. **`try_lease()`'s guide pseudocode never actually computes `granted`** —
   it sets `granted = requested` unconditionally, with a comment saying to
   "derive actual granted amount from the transaction delta." Implemented
   here by capturing the real pre-transaction pool size inside the
   transaction's own retry-safe closure (see `fleet_client.try_lease`'s
   docstring for why this is correct even though Firebase may re-invoke the
   closure on a conflicting concurrent write).
3. **`global_cooldown_until` as a literal future server timestamp** — the
   guide names the field but a bare `ServerValue.TIMESTAMP` sentinel can
   only resolve to "now," never "now + N seconds," server-side. Implemented
   by reading a server-authoritative "now" via the new
   `firebase_client._fb_server_now_ms()` round trip once, then adding the
   cooldown duration locally to that already-server-sourced value — no
   device's local wall clock is ever consulted, honoring guide 3.4/4.7's
   caution while still producing a genuinely future expiry point.
4. **`<project>` scoping ambiguity** — the guide's intro describes this
   layer as coordinating "across all MPSAS server instances sharing one
   Firebase project / Google Drive quota" (singular), while 3.2's schema
   scopes everything under a `<project>` segment ("so unrelated projects
   never throttle each other"). This implementation treats `<project>` as
   the same per-sync-folder `project` string already used everywhere else
   in this codebase (`ProjectSync/{project}/...`), meaning a device syncing
   N projects gets N independent Fleet token pools, not one pool per
   device. **Section 4 should confirm this is the intended interpretation**
   — if it isn't, every `project` parameter in `fleet_client.py` is the one
   thing that would need to change, not the underlying algorithms.
5. **`MONITOR_TICK_INTERVAL` doesn't exist yet** (guide 3.6's "2 x
   MONITOR_TICK_INTERVAL" staleness threshold) — it's owned by Section 4's
   `throttle_monitor.py`, which doesn't exist until Section 4.
   `fleet_client.DEFAULT_TICK_INTERVAL_SECONDS = 5` is an explicitly-flagged
   placeholder default for standalone/test use only. **Section 4 must pass
   the real `MONITOR_TICK_INTERVAL` into `reclaim_stale_leases()`'s
   `tick_interval` argument explicitly** rather than let callers rely on
   this fallback.
6. **How often to re-check server time** — guide 3.4 wants cooldown checks
   to be "a cheap read, same tick as Gate 0," which a fresh Firebase round
   trip every tick would violate. This implementation caches the
   local-vs-server clock skew and refreshes it at most once per
   `CLOCK_SKEW_REFRESH_SECONDS` (30s, this module's own choice, not
   guide-specified) rather than probing on every check.

None of these change the zero-behavior-change guarantee above — they only
affect what a *future* caller would observe once Section 4 starts actually
calling these functions.

## Live credentials — still not touched

Same as v25.1/v25.2: `serviceAccountKey.json`, `client_secrets.json`, and
`token.json` are carried through **byte-for-byte unchanged** (verified via
`diff` against the uploaded v25.2 project) — confirmed as part of this
release's assembly. No new credentials were generated or inserted.
`fleet_client.py`'s functions *would* make real Firebase reads/writes
(`Fleet/<project>/...`) once something actually calls them — but nothing
does automatically in this release, so no new Firebase traffic occurs from
this upgrade by itself. `firebase_client._fb_server_now_ms()` fails
gracefully (returns `None`, logs a `WARNING`, not a crash) if Firebase is
unreachable, same fallback posture as every other `_fb_*` helper in that
file.

This zip is provided with the real project credentials intact, as
requested, on the understanding that this is a development-phase build —
the same handling as every prior version in this series. Treat it the same
way you'd treat the original: don't post it publicly or commit it to a
public repo.

## For future developers — Section 4 depends on Sections 1-3's choices

In addition to the full caution list already in `CHANGES_v25.1.md` and
`CHANGES_v25.2.md` (still all applicable), Section 3 adds:

1. **Gate 4 still isn't wired to anything.** `fleet_client.try_lease()`
   exists and is unit-tested, but nothing in this release calls it from a
   real concurrency decision. Per guide 3.3's caution box (repeated in
   4.7): effective concurrency must always be
   `min(local_derived_limit, tokens_granted)` — Section 4's
   `throttle_monitor.py` is where that `min()` has to actually be computed
   and fed into `transfer.py`'s executor sizing. **Do not let Gate 4
   increase concurrency without checking a fresh lease from here** — that's
   exactly the thundering-herd problem this whole layer exists to prevent.
2. **`init_fleet_quota()` is not called anywhere.** Section 4 must call it
   once per project at startup (idempotent, safe from multiple racing
   servers — see its docstring) before the first `try_lease()` call for
   that project, or the first `try_lease()` will silently bootstrap from
   `DEFAULT_QUOTA_TOKENS_MAX`/`DEFAULT_QUOTA_REFILL_RATE` instead of the
   real Drive-derived quota values `init_fleet_quota()` is meant to seed.
3. **`apply_token_refill()` is not called on any cadence.** Without a
   periodic caller (Section 4's monitor tick), the shared pool only ever
   shrinks (via `try_lease`) and never refills — every project's fleet will
   eventually stop granting leases entirely. This is not a bug in this
   release (nothing calls `try_lease` automatically either, so the pool
   never actually shrinks yet) but it is the very first thing that will go
   wrong if Section 4 wires up `try_lease` calls before also wiring up
   refill calls on the same tick loop.
4. **`write_heartbeat()` is not called on any cadence.** Section 4 should
   call it once per tick (or once per N ticks) per actively-syncing
   project, both for the `fleet_metrics` observability the guide's schema
   defines and because `reclaim_stale_leases()`'s staleness detection for
   *leases* (not `fleet_metrics`) is driven by `try_lease()`'s own
   heartbeat-refresh, which only happens when `try_lease` is actually
   called — a device that stops calling `try_lease` (e.g. because Gate 0
   is denying it locally) will look "stale" and have its unused lease
   reclaimed, which is the **correct** behavior, not a bug — flagging it
   here so it isn't mistaken for one during Section 4 testing.
5. **Replace `fleet_client.DEFAULT_TICK_INTERVAL_SECONDS` call sites** with
   the real `MONITOR_TICK_INTERVAL` once `throttle_monitor.py` defines it —
   see judgment call #5 above. Grep for `DEFAULT_TICK_INTERVAL_SECONDS`.
6. **Replace `DEFAULT_QUOTA_TOKENS_MAX` / `DEFAULT_QUOTA_REFILL_RATE`**
   with real Drive-documented quota numbers before relying on them in
   production — these are conservative placeholders, not measurements, the
   same caveat as `calibration.AVG_WORKER_MB_FOOTPRINT_ESTIMATE` from
   Section 2. Grep for `TODO(Section 4)`.
7. **Confirm the `<project>` scoping judgment call (#4 above) matches
   intent** before Section 4 starts writing real Fleet data — this is the
   one design decision in this release most likely to need revisiting, and
   it's isolated to the `project` parameter threading throughout
   `fleet_client.py`, not the underlying token-bucket/cooldown/reclaim
   algorithms.
8. **Run the guide's Table 16 tests 6-8** (thundering herd, fault
   injection / kill-a-server-mid-lease, clock skew) once Section 4's
   `throttle_monitor.py` exists and Gate 4 is actually wired to
   `try_lease()` — these require ≥2-3 real running instances (guide Table
   17, rollout step 5) and cannot be meaningfully exercised by this
   release's mocked-Firebase unit tests, which only verify the algorithms
   in isolation.
9. **Keep every caution from the guide's full list (4.7) that Section 3
   touches directly:** no bypassing the fleet lease from a local gate (#1
   above), server timestamps only for shared flags (honored throughout
   `fleet_client.py` — grep for `_get_server_now_ms`, never `time.time()`
   in a comparison against a Firebase-stored value), and the 9,000-11,000
   files/hour baseline stays a live floor to be enforced in Section 4.3,
   not something this release does anything about.

## Rollback

Deleting `sync_engine/fleet_client.py` and `tests/test_fleet_section3.py`,
reverting `sync_engine/calibration.py`'s `_fleet_cooldown_active()` back to
the unconditional `return False` stub (or reverting `calibration.py`
entirely to its v25.2 version — the `project` parameter on
`run_startup_calibration()` is optional and additive, so either revert is
safe), reverting the small `_fb_server_now_ms()` addition to
`sync_engine/firebase_client.py`, reverting the additive exports in
`sync_engine/__init__.py`, and reverting the `gui.py`/`VERSION` bump
returns the project to v25.2 behavior. As with v25.1/v25.2, nothing outside
these files changed, and nothing in the shipped app calls any of this new
code by default, so rollback carries no risk to the running system.
