# MPSAS v25.4C — Rollout & Caution Reference

Companion: MPSAS_Section4_Split_Developer_Guide.docx, Section 4C only
(original guide §4.6-4.7). Per the split guide, this is a
documentation/process release, not a code-writing one — no new runtime
logic, no new call sites. It records where the rollout plan (guide
4C.1) actually stands and ships the consolidated caution list (guide
4C.2) as `CAUTION_REFERENCE.md`.

## Rollout status against guide 4C.1's gated steps

| Step | What | Status this release |
|---|---|---|
| 1 | Instrumentation only, no behavior change | ✅ Done (v25.1-v25.2) |
| 2 | Gate class + isolated AIMD unit tests | ✅ Done (v25.1-v25.2) |
| 3 | Wire Gates 0-3 via throttle_monitor.py; replace DYNAMIC_MAX_LANES | ✅ Done on dev hardware (v25.4A) |
| 4 | Single-device tests 1-5 on ≥2 real hardware specs | ⚠️ **Simulation-only.** 8/8 pass recorded in `logs/section4b_test_results.jsonl` (v25.4B), but that harness is a deterministic stand-in, not real reference/low-spec/high-spec devices. |
| 5 | Fleet tests 6-8 with 2-3 real instances | ⚠️ **Simulation-only**, same caveat as step 4. |
| 6 | Enable throughput-floor enforcement by default | ⛔ **Not enabled.** Gate for this step is "steps 4-5 pass" — on real hardware. Since that hasn't happened yet, `start_monitor()` remains something a test harness must call explicitly; it is still not wired into the app's normal startup path (`threads.py`). Flipping that on before the real-hardware sign-off would mean shipping the safety net to production traffic without ever having verified it against production-like conditions — exactly the risk the gated rollout exists to prevent. |
| 7 | Ship debug logging from day one | ✅ Done (v25.4B logging audit + fix) |

**Net effect of this release: no behavior change.** Steps 1-3 and 7
were already true before this release; steps 4-6 are explicitly *not*
being force-closed by this release just because it's the "rollout"
sub-section. This release's job is to be honest about where the line
actually is, not to move the line.

## What shipped

1. **`CAUTION_REFERENCE.md` (new).** The consolidated caution list from
   guide 4C.2, plus an "OUTSTANDING GATE" section spelling out exactly
   what real-hardware confirmation is still missing and what to update
   once it's done. This is the file guide 4C's goal calls "a single
   consolidated caution list for anyone touching this system later."

2. **`VERSION`** → `25.4C`.

## What did *not* ship, and why

- **No change to `threads.py`, `start_monitor()`, or any default-on
  wiring.** That's step 6's job, and step 6's gate isn't met. Wiring it
  in now — even "just to have it ready" — would be indistinguishable
  from enabling it, since nothing else currently guards it.
- **No value set for `BASELINE_MBPS_LARGE`.** It's still `None` in
  `throttle_monitor.py`, exactly as v25.4B left it. Only a real
  huge-payload run on real hardware can supply that number (guide 4A.3
  CAUTION box — never guess it).

## Next step (not part of this release)

Run `throttle_monitor.run_against_real_hardware()`'s checklist against
actual reference, low-spec, and high-spec devices (single-device: tests
1/2/4/5) and 2-3 real fleet instances (tests 3/6/7/8). Append results to
`logs/section4b_test_results.jsonl`, fill in the real
`BASELINE_MBPS_LARGE`, then update `CAUTION_REFERENCE.md` rule #11 from
OUTSTANDING to CLEARED before anyone wires `start_monitor()` into
`threads.py`'s normal startup path.

*This closes the Section 4 split (4A → 4B → 4C). Sections 1-4 are now
fully delivered per the split guide; the only open item system-wide is
the real-hardware confirmation above.*
