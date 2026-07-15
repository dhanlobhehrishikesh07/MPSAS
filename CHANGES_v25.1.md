# MPSAS v25.1 — Dynamic Multi-Gate Throttling, Section 1 (Design Principles & Gate Contract)

Implements **Section 1 only** of `MPSAS_Dynamic_MultiGate_Developer_Guide.docx`
("Design Principles & Gate Contract"). Sections 2 (Per-Device Gates &
Calibration), 3 (Fleet Coordination Layer), and 4 (Integration, Testing &
Rollout) are **not** implemented in this version — see "What's deliberately
NOT done yet" below.

## Scope

Per the guide's Table 0, Section 1 touches L0 only:

- `sync_engine/config.py` — new constants (vocabulary), no logic.
- `sync_engine/gate.py` — **new file**. `GateSpec`/`GATE_TABLE` (static
  metadata for the five gates) and the `Gate` class contract (guide 2.2's
  constructor/attributes), with `record_sample()`/`evaluate()` deliberately
  raising `NotImplementedError` — the AIMD math they'd contain is Section 2's
  job, not Section 1's ("agree on vocabulary and hard rules before any code
  is written").
- `sync_engine/__init__.py` — additive export of `Gate`, `GateSpec`,
  `GATE_TABLE`, `GATE_NAMES` from the facade.
- `gui.py` — window title bumped `v24` → `v25.1` (was never updated when
  the v25 logging-pipeline fix shipped; unrelated cosmetic fix, bundled here
  since a version bump was requested).
- `VERSION` — new file, `25.1`, for tooling that wants a single source of
  truth for the running version.

## Zero behavior change — verified

This release is **purely additive**. `DYNAMIC_MAX_LANES` (config.py) is
still the value `state.py` reads to size `TRANSFER_SEMAPHORE`; nothing new
in this release is imported by `state.py`, `transfer.py`, `sync_ops.py`, or
any other module that runs during a real sync. `sync_engine/gate.py` is
importable and its `Gate()` constructor is safe to call, but nothing calls
it yet.

- `python -m py_compile` clean across every changed/new file.
- Full-tree diff against v25: changes are confined to the five files listed
  above; zero diff anywhere else, including every file under `sync_engine/`
  other than `config.py`, `gate.py`, `__init__.py`.
- `import sync_engine as core` smoke-checked: imports cleanly, `Gate`,
  `GateSpec`, `GATE_TABLE`, `GATE_NAMES` are all reachable from the facade.

## Non-negotiable success criteria (guide, applies to every section)

Because this release changes no runtime code path, every criterion is
trivially sustained — there is nothing to regress yet:

| Metric | Status after this release |
|---|---|
| Small-file burst throughput (9,000–11,000 files/hour) | Unchanged — same code path as v25 |
| Success rate (no retry/warning) | Unchanged |
| Accuracy (chunk hash verify pass) | Unchanged |
| Huge single-payload throughput | Unchanged |
| Behavior across mixed device specs | Unchanged |

Sections 2–4 are where these criteria actually get exercised — Section 4.4
is the first point at which the 8-test protocol runs against real gate
behavior.

## Live credentials — deliberately not touched

`serviceAccountKey.json`, `client_secrets.json`, and `token.json` are
carried through unchanged from the uploaded project. No new credentials
were generated or inserted anywhere in this change — Section 1 has no
reason to touch Firebase/Drive auth, and fabricating "live" credential
values isn't something that can be done meaningfully (a working service
account key or OAuth token has to come from your own Google Cloud/Firebase
console). Since this zip does carry your real keys, treat it the same as
you would the original: don't post it publicly or commit it to a public
repo — see "For future developers" below.

## For future developers — Sections 2, 3, 4 depend on getting Section 1 right

These are the guide's own caution flags (4.7), repeated here since they're
the ones most likely to get quietly violated during a later refactor:

1. **No hand-picked ceiling, ever.** If a gate climbs too high in testing
   (Section 2), fix it with a tighter `safety_ceiling` formula (guide 2.3)
   or a stricter window rule (2.5) — never an arbitrary constant. That's
   exactly the pattern this upgrade is removing (the old
   `min(16, CPU_CORES*2)`).
2. **No absolute AIMD steps.** Every increase/decrease must stay relative
   to the device's own calibrated baseline (2.4), or the same code will
   misbehave on a 4-core laptop vs. a 32-core server.
3. **No single-sample decisions.** `Gate.evaluate()` (Section 2) must
   require the windowed, two-signal decrease check from 2.5 — reacting to
   the latest sample only was flagged twice in the design review as the
   #1 way this kind of system ends up worse than the static config it
   replaces.
4. **Don't calibrate under fleet load** (2.4/Section 3) — check the
   Section 3 global-cooldown flag before running the calibration pass, or
   tag results "taken under load" so they aren't treated as a device's
   true ceiling.
5. **No bypassing the fleet lease from a local gate** (Section 3) — Gate 4
   must always be `min(local_derived_limit, tokens_granted)`.
6. **Server timestamps only for shared Firebase flags** (`global_cooldown_until`,
   heartbeats) — never local device time; clock skew across the fleet will
   make the cooldown flag inconsistent otherwise.
7. **Track two separate baselines** (Section 4.3) — small-file-burst
   files/hour and huge-payload MB/s are not the same number; don't blend
   them or normal file-size variance will trip false positives.
8. **The 9,000–11,000 files/hour number is a live floor, not a one-time
   target** — Section 4.3 must keep checking it every tick, not just at
   release time.
9. When implementing Section 2's `Gate.evaluate()`, keep the asymmetry:
   decrease is the safe/fast path, increase is the cautious/slow path. Any
   future change that makes increases faster/larger than decreases is
   moving away from this design.
10. `sync_engine/gate.py` is L0 (per `MODULARIZATION.md`'s layering rule) —
    keep it dependency-free of everything above L0. Section 2's
    `calibration.py` and the extensions to `state.py` are L1 and may import
    `gate.py`, not the other way around.

## Rollback

Trivial: this release has no consumers of the new code yet. Deleting
`sync_engine/gate.py`, reverting the three lines added to
`sync_engine/config.py` and `sync_engine/__init__.py`, and reverting the
`gui.py` title string returns the project to a byte-for-byte v25 behavior
(already verified above via full-tree diff).
