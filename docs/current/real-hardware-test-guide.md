> **Document status: Partly old.** See the [register](../governance/DOCUMENT_REGISTER.md).

# MPSAS v25.4C — Real-Hardware Test Guide
### Dynamic Multi-Gate Throttling: full end-to-end test plan

This is the guide for the one thing simulation *can't* prove: that Gates
0–4, fleet coordination, and the throughput floor behave correctly on
real devices, real networks, and a real Firebase project. Everything
below maps to guide §4B.1's 8 tests, but run for real instead of mocked.

---

## 0. Before you touch hardware

**Fix this first (2-minute fix, not blocking but do it now):**
`gui.py` line 149 still says `"MPSAS v25.3"` — bump it to `25.4C` and log
it in the next CHANGES file, matching the v25.1–v25.3 convention.

**Environment checklist:**
- [ ] A real Firebase project (not the mock used in simulated tests) —
  same `FIREBASE_KEY` / `FIREBASE_URL` your app normally uses.
- [ ] `ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT` stays `False` for now — you're
  measuring, not enforcing yet.
- [ ] `BASELINE_MBPS_LARGE` stays `None` for now — test 2 below is what
  fills this in.
- [ ] Confirm nothing calls `start_monitor()` automatically anywhere —
  you'll trigger it manually for each test (`grep -rn "start_monitor(" .`
  should only show the definition + your manual test scripts).

**Hardware you need — 3 machines minimum:**

| Role | What it's for |
|---|---|
| **Reference** | Your "normal" target device — mid-spec laptop/server, whatever most fleet members will actually be. |
| **Low-spec** | Deliberately underpowered — old laptop, throttled VM, budget phone if this runs there. |
| **High-spec** | Deliberately overpowered — should never feel throttled. |

Tests 6–8 (fleet tests) need **2–3 instances running simultaneously**
against the *same* Firebase project — these can be 2–3 of the machines
above, or 2–3 processes on one machine if you can't get separate boxes,
though real separate machines is better for real network-latency
variance.

---

## 1. How to actually run a test

There's no single "run all" button for the real-hardware pass —
`run_against_real_hardware()` in `tests/test_throttle_monitor_section4b.py`
is intentionally just a checklist docstring, so you drive it manually:

```python
import sync_engine as core

core.start_monitor("your_project_name")   # tick_interval defaults to 5s
# ... let it run for the duration specified per test below ...
core.stop_monitor()
```

While it's running, pull live numbers any time with:

```python
core.get_gate4_limit()                 # current derived concurrency limit
core.LOCAL_GATES                       # per-gate state (admission/bandwidth/disk_io)
core.get_recent_completions()          # rolling completion data (via state module)
```

And watch the log — `logs/server_debug.log` — for the WARNING lines,
since those are the ones that matter (decreases, cooldowns, breaches,
lease reclaims per the 4B.2 logging standard).

---

## 2. The 8 tests — what to actually do on real hardware

### Test 1 — Small-file burst
**Machine:** reference hardware.
**Do:** Point a real project directory with hundreds of small files at
the sync engine, `start_monitor()`, let it run **≥5 minutes** under
sustained small-file traffic.
**Watch:** rolling files/hour via `get_recent_completions()`.
**Pass if:** ≥9,000 files/hour, trending toward or above 11,000.
**This also validates:** rule #6 (the baseline is a live floor, not a
one-time check) — confirm it stays above baseline for the whole window,
not just at the start.

### Test 2 — Huge single payload
**Machine:** reference hardware.
**Do:** Sync one very large file (multi-GB) alone, `start_monitor()`
running, for ≥5 minutes.
**Watch:** sustained MB/s.
**Pass if:** no regression vs. your known-good MB/s for this workload.
**Important:** this run is what fills in `BASELINE_MBPS_LARGE` — record
the sustained MB/s you measure and hand-set that constant afterward.
Per rule #8, don't blend this number with the small-file baseline —
they stay two separate constants.

### Test 3 — Mixed workload
**Machine:** reference hardware.
**Do:** Run the small-file burst and the huge payload *concurrently*.
**Watch:** Gate 1 (bandwidth) and Gate 2 (disk_io) limits over time.
**Pass if:** neither workload starves the other — the burst doesn't
stall waiting on the huge transfer, and the huge transfer doesn't get
strangled by burst traffic.

### Test 4 — Low-spec device
**Machine:** low-spec.
**Do:** Same small-file burst, `start_monitor()` for ≥5 minutes.
**Watch:** Gate 4's derived limit (`get_gate4_limit()`) over the run.
**Pass if:** it never collapses to 0 permits and never permanently
stalls — forward progress continues even if slow. (Recall the code has
a defensive floor of 1 permit built in for exactly this reason — confirm
that floor actually holds on real hardware, not just in the mock.)

### Test 5 — High-spec device
**Machine:** high-spec.
**Do:** Same workload, ≥5 minutes.
**Pass if:** throughput isn't held below what the hardware can actually
do — no artificial ceiling (rule #1). If it plateaus well below what the
box is clearly capable of, that's a real finding, not a pass.

### Test 6 — Fleet thundering herd
**Machines:** 2–3 instances, same Firebase project, started together.
**Do:** `start_monitor()` on all instances within a few seconds of each
other, all requesting leases simultaneously.
**Watch:** `try_lease` grants across instances — sum of granted tokens
across all instances vs. the pool max.
**Pass if:** the token bucket prevents the fleet from collectively
exceeding the shared quota, even though every instance asked for more
than its fair share at once.

### Test 7 — Fault injection (kill a server mid-lease)
**Machines:** 2+ instances.
**Do:** Let one instance acquire a lease, then kill that process/machine
outright (not a graceful shutdown).
**Watch:** the other instance(s)' view of the pool over time.
**Pass if:** the dead instance's tokens are reclaimed within
**2 × MONITOR_TICK_INTERVAL** (2 × 5s = 10s) of its last heartbeat, via
`reclaim_stale_leases`.

### Test 8 — Clock skew
**Machines:** 2 instances.
**Do:** Deliberately offset one machine's system clock (few minutes
either direction), then trigger a cooldown from the other instance.
**Watch:** whether the skewed machine's cooldown/lease behavior is
affected.
**Pass if:** completely unaffected — this is the one place local wall
time must never leak in (rule #5); everything should route through
`_get_server_now_ms()`.

---

## 3. Recording results

Append each real run to `logs/section4b_test_results.jsonl` in the same
shape as the existing simulation entries, but note it's a real run —
e.g. add `"hardware": "reference-laptop-2024"` or similar to the
metrics dict so future-you can tell simulated and real entries apart at
a glance. Then update `CAUTION_REFERENCE.md`'s **OUTSTANDING GATE**
section: move rule #11 from OUTSTANDING to CLEARED, with the date and
hardware used, per the file's own instructions.

---

## 4. Only after all 8 pass for real

1. Hand-set `BASELINE_MBPS_LARGE` from test 2's measured number.
2. Flip `ENABLE_THROUGHPUT_FLOOR_ENFORCEMENT = True`.
3. Wire `start_monitor()` into actual startup (`threads.py` or wherever
   your other background threads — janitor, reconciliation — get
   started), replacing "must be called explicitly."
4. Watch it in production for a while before fully trusting it — the
   guide's own step 6 note applies: *if the floor triggers constantly,
   something upstream is miscalibrated, investigate before disabling
   the check.*

---

## 5. What tends to go wrong on real hardware (that simulation can't show you)

- **Low-spec thermal throttling** — a device that starts fast and
  degrades over the 5-minute window as it heats up. Simulated
  "low-spec" is just smaller mock numbers; it can't fake a mid-run
  slowdown. Watch the trend, not just the average.
- **Real network jitter on the fleet tests** — thundering-herd and
  stale-lease-reclaim timing assumptions (the `2×MONITOR_TICK_INTERVAL`
  window) are based on Firebase round-trip being fast and stable.
  Cross-region or high-latency networks can blow past that window
  legitimately — if test 7 fails, check whether it's a real bug or just
  a too-tight timing assumption for your actual network conditions.
- **Clock skew test needs a real offset**, not a mocked one — actually
  change the system clock (or use a container/VM where you can), since
  the whole point is proving server-timestamp discipline holds against
  a real skewed local clock, not a patched `time.time()`.
- **Disk I/O contention** on the mixed workload test looks very
  different on a real spinning disk vs. an SSD vs. a network drive —
  if you can, run test 3 on whatever storage your actual fleet uses,
  not whatever's fastest to test on.
