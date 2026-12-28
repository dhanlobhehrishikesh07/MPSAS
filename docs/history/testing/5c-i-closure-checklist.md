> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

**MPSAS v25.5C‑i — Reference-Hardware Closure Checklist**

*Final outstanding item before Section 5C is closed and 5D begins*

1\. Purpose

All in-process logic for 5C (real BASELINE_MBPS_LARGE from 5C‑ii, plus
the dedicated large-payload pool and proportional cap from 5C‑i) is done
and passing in the full regression suite. The one remaining gap is a
real-hardware confirmation: with the new dedicated large-payload pool
now sitting alongside the small-file pool, does the device still sustain
the small-file baseline of 9,000–11,000 files/hour? This is a
confirmation, not a new derivation — no new numbers are being produced,
only checked.

2\. Scope

|                      |                                                                                             |
|----------------------|---------------------------------------------------------------------------------------------|
| **Build under test** | MPSAS_v25_5C_i (complete tree)                                                              |
| **Test**             | Test \#1 — small-file baseline                                                              |
| **Environment**      | Real reference hardware — NOT simulation                                                    |
| **Pass condition**   | 9,000–11,000 files/hour sustained, with LARGE_PAYLOAD_SEMAPHORE present                     |
| **Optional add-on**  | Test \#3 condition (mixed workload) if a large payload happens to run concurrently          |
| **Outcome if pass**  | Mark Section 5C fully closed → begin 5D                                                     |
| **Outcome if fail**  | Tune LARGE_PAYLOAD_POOL_RESERVE_PCT in config.py — pool-split logic itself is not suspected |

3\. Setup

> **☐** Deploy the MPSAS_v25_5C_i build onto the actual reference
> machine (not a VM/simulation).
>
> **☐** Ensure sync_engine/state.py's initialize_local_gates() runs
> fresh on this device.
>
> *Do not reuse an old calibration cache — LOCAL_BASELINE_MBPS_LARGE
> must come from this device's own hardware, freshly measured.*

4\. Run

> **☐** Kick off the same small-file burst workload test \#1 has always
> used (many small files, no large payloads mixed in).
>
> **☐** Let throttle_monitor.py's monitor loop run for at least a few
> minutes.
>
> *Needs enough ticks for Gate 4 and the proportional cap to settle —
> the first tick alone is not representative.*

5\. Confirm

> **☐** Pull the per-tick log line printed by \_run_tick — specifically:
> small_share_ceiling, large_target, and measured files/hour.
>
> grep -E "small_share_ceiling\|large_target" \<log file\>
>
> **☐** Measured files/hour falls in the 9,000–11,000+ range (same as
> pre-5C).
>
> **☐** small_share_ceiling is not visibly starved just because
> LARGE_PAYLOAD_SEMAPHORE now exists alongside it.
>
> **☐** (Optional) If a large-payload transfer runs concurrently during
> the window, re-check test \#3's condition too — neither pool collapses
> to floor while the other is active.
>
> *This is the same real-hardware category of check as test \#1, so it's
> convenient to fold in if it happens naturally — not a required
> separate run.*

6\. Decision

**✅ PASSES**

- Mark Section 5C fully closed.

- Move on to 5D (requeue / throughput-floor enforcement wiring).

**❌ FAILS**

- Prime suspect: LARGE_PAYLOAD_POOL_RESERVE_PCT in config.py is too
  aggressive for this specific hardware — that is the one constant worth
  tuning.

- Not suspected: the pool-split logic itself, which the simulation suite
  has already proven structurally sound.

- After tuning the percentage, re-run this same checklist from Section 4
  (Run) before re-confirming.

7\. Reference — what's already done (no action needed)

For context, confirmed complete via the existing regression suites
(in-process logic proof, not a substitute for the hardware pass above):

- test_throttle_monitor_section4b.py — 8/8 (includes test \#1 and test
  \#3 in-process)

- test_gate_section2.py — 9/9

- test_calibration_section5a.py — 12/12

- test_units_section5b.py — 11/11

- test_calibration_section5c_ii.py — 10/10

- test_fleet_section3.py — 15/15

- test_pool_split_section5c_i.py — 18 new tests covering the shared
  classifier, independent pool grow/shrink, target derivation, and the
  proportional-cap invariant

*Once the box above under Section 6 is checked PASS with real numbers
recorded, 5C is closed.*
