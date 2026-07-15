# MPSAS v25.4E — Fleet-Quota Pool Key Fix (final wiring pass)

Companion: MPSAS_Section4_Split_Developer_Guide.docx Section 4A/4C,
CAUTION_REFERENCE.md rule #4 ("No bypassing the fleet lease from a local
gate — a device that ignores the lease can blow the shared quota alone")
and rule #11 (real-hardware sign-off). This release fixes a real
integration bug found while reviewing a genuine two-real-device test
session (real Firebase project `oneclickserver-new`, devices
`LAPTOP-KQPCUKIE_MPSAS_v25_4B_send` and `DESKTOP-Q7KSOES_MPSAS_v25_4B_rec`).

## The bug

`threads.py`'s `ServerThreadManager.start()` (wired in v25.4D) called:

```python
core.start_monitor(server_name)
```

passing this device's own unique identity as the fleet-quota `project`
key. Two different real devices always have two different `server_name`
values, so each one ended up with its own separate `Fleet/<server_name>/…`
tree in Firebase — every fleet-quota check (`try_lease`, heartbeats,
stale-lease reclaim, global cooldown) was scoped to a pool of one. The
two devices in the real test session never actually contended for a
shared quota at all; single-device throttling (Gates 0-3) worked
correctly the whole time, which is why it wasn't obvious from behavior
alone — only visible by checking `server_debug.log` for `[Fleet]` lines
under a project key common to both devices, and finding none.

`fleet_client.py`'s own module docstring (guide 3.1, "five waiters, one
kitchen") is explicit about what the pool key is supposed to represent:
the ONE Drive quota / ONE Firebase project every device in the fleet
shares. That's neither a per-device value (breaks sharing, as above) nor
a per-sync-project value (a single server process runs many sync
projects at once — see `threads.py._start_project_threads()` — so there's
no single "the project" available at monitor-start time even if it were
the right scope).

## The fix

- **`sync_engine/config.py`** — new `FLEET_POOL_KEY` constant, derived
  from the existing `FIREBASE_URL` (e.g. `oneclickserver-new`). Every
  device built against the same Firebase project gets the identical key
  automatically; a build pointed at a different Firebase project
  naturally gets a different, independent pool — which is correct.
- **`sync_engine/__init__.py`** — re-exports `FLEET_POOL_KEY` through the
  facade, same as every other config constant.
- **`threads.py`** — `start()` now calls `core.start_monitor(core.FLEET_POOL_KEY)`
  instead of `core.start_monitor(server_name)`.

**Nothing else changes.** Per-device identity for lease bookkeeping and
heartbeats was already correctly independent of the `project` argument
(`fleet_client.py` resolves it internally via `get_device_name()`), so
this is a one-line call-site fix, not a fleet_client.py redesign.

## What this does NOT do

- Does **not** flip `ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT` — still `False`.
- Does **not** set `BASELINE_MBPS_LARGE` — still `None`.
- Does **not** mark CAUTION_REFERENCE.md rule #11 CLEARED.

This release finishes the *wiring* (Section 4A/4C's code-integration
job) so that when real multi-device Firebase testing is run manually per
`MPSAS_Real_Hardware_Test_Guide.md`, the fleet-lease/thundering-herd/
fault-injection/clock-skew tests (guide tests 6-8) will actually exercise
a shared pool between real devices instead of silently no-op'ing each
into its own pool. Running that protocol, recording results, and moving
rule #11 to CLEARED is still a separate, manual step — see
`CAUTION_REFERENCE.md`'s own OUTSTANDING GATE section for exactly what's
still required and where to record it.
