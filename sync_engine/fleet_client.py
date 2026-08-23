"""
sync_engine.fleet_client
─────────────────────────
Layer L1 — Shared client-adjacent logic. Section 3 of
MPSAS_Dynamic_MultiGate_Developer_Guide.docx ("Fleet Coordination Layer").

Per the guide's Table 0, this is a NEW, additive module. Its job is the one
thing per-device gates (Section 1-2) cannot see: several MPSAS servers can
each independently observe a healthy LOCAL window and increase at roughly
the same monitor tick, and jointly exceed the ONE Drive quota / ONE Firebase
project they all share, even though every device's own gates reported
healthy right up to that instant (guide 3.1 — "five waiters, one kitchen").

Implements, exactly as scoped by the guide:
  * 3.2 — the `Fleet/<project>/...` Firebase schema (documented below,
    written to lazily by the functions that need it — nothing pre-creates
    the tree).
  * 3.3 — `try_lease()`, a bounded token-bucket lease extending the existing
    `firebase_client._fb_transaction` atomic-update pattern.
  * 3.4 — `write_global_cooldown()` / `is_global_cooldown_active()`, the
    global cooldown broadcast, using server-authoritative time throughout
    (never local device time — guide's explicit caution, repeated in 4.7).
  * 3.5 — `compute_resume_delay()`, the jitter-on-re-increase formula,
    verbatim from the guide's snippet.
  * 3.6 — `write_heartbeat()` / `reclaim_stale_leases()`, the stale-lease/
    heartbeat expiry pattern, reusing the same "abandoned entry" shape
    already established by RETRY_WAIT_SECONDS (config.py) per the guide's
    own instruction not to invent a second timeout convention.

This section was additive when it landed, per the guide's own framing
("does not touch the existing ProjectSync/* Firebase paths") and this
project's zero-behavior-change convention (CHANGES_v25.1.md,
CHANGES_v25.2.md). That is no longer the current state: Section 4's
throttle_monitor.py now calls several of these functions automatically
every tick — init_fleet_quota() (on start_monitor()), is_global_cooldown_
active(), try_lease(), apply_token_refill(), write_heartbeat(), and
reclaim_stale_leases() — and start_monitor() itself runs by default from
threads.py:81 on every server start. Gate 4's
`min(local_derived_limit, tokens_granted)` wiring (guide 3.3 caution box,
4.7) is live, not pending.

PENDING, still open in this release (see each function's own docstring
for detail):
  * 3.5 — `compute_resume_delay()` is implemented and unit-tested in
    isolation, but never called from throttle_monitor.py's tick loop —
    confirmed dead code by grep. A device coming off a shared cooldown
    does not currently get resume jitter.
  * DEFAULT_QUOTA_TOKENS_MAX / DEFAULT_QUOTA_REFILL_RATE below are still
    conservative placeholders, not Drive's real documented quota.

── Firebase schema (guide 3.2, additive) ───────────────────────────────────
Fleet/
  <project>/
    quota_tokens: <int>              # shared pool, atomic transaction only
    quota_tokens_max: <int>          # refill ceiling, from Drive's documented quota
    quota_refill_rate: <int>         # tokens/sec added back
    global_cooldown_until: <int ms>  # server-clock epoch ms; see JUDGMENT CALL below
    global_cooldown_reason: <str>
    global_cooldown_by: <str>        # device name that declared the cooldown
    leases/
      <device_name>/
        tokens: <int>                # tokens currently held by this device
        last_heartbeat: <server_timestamp>
    fleet_metrics/
      <device_name>/
        files_per_hour: <float>
        success_rate: <float>
        last_heartbeat: <server_timestamp>

JUDGMENT CALL — `leases/<device_name>/` is NOT in the guide's 3.2 diagram.
The guide's schema tracks only a single shared `quota_tokens` scalar plus
per-device `fleet_metrics` (throughput/success-rate reporting, not token
bookkeeping). But 3.6 requires "token leases ... carry a last_heartbeat"
and says a dead device's tokens must be "folded back into the pool" — that
is impossible to implement correctly without knowing *how many* tokens a
now-silent device is currently holding. `leases/<device_name>/` is added
here, additively, as the minimum bookkeeping needed to make 3.6 concretely
implementable rather than a formula with an undefined input (the same shape
of gap Section 2 hit with `latency_threshold_ms` and
`avg_worker_mb_footprint`, and resolved the same way: flag it explicitly,
pick the smallest reasonable implementation, document it here for review).

JUDGMENT CALL — `<project>` scoping. The guide's own intro line describes
this layer as coordinating "across all MPSAS server instances sharing one
Firebase project / Google Drive quota" (singular), while 3.2's path uses
`<project>` as a scoping segment ("so unrelated projects never throttle
each other"). This module treats `<project>` as the same per-sync-folder
`project` string already used everywhere else in this codebase
(`ProjectSync/{project}/...` — see journal.py, transfer.py, inventory.py)
for vocabulary consistency, rather than inventing a second meaning of
"project". This does mean a device syncing multiple projects has one Fleet
token pool per project, not one pool for the whole device — flagged for
Section 4 review alongside the other interpretive choices in this upgrade.

JUDGMENT CALL — `global_cooldown_until` as a literal future server
timestamp. A bare `ServerValue.TIMESTAMP` sentinel only ever resolves to
"the moment this write is committed" — it cannot express "now + N seconds"
server-side. To honor guide 3.4/4.7's "server timestamps only, never local
device time" while still storing a genuinely *future* expiry point, this
implementation reads a server-authoritative "now" via
`firebase_client._fb_server_now_ms()` (a set+get round trip, itself fully
server-resolved) ONCE, adds the cooldown duration to that server-sourced
value locally, and writes the resulting number. The arithmetic happens in
Python, but both its input (server "now") and everything downstream that
compares against it are server-clock-relative, not wall-clock-relative —
no device's local clock is ever consulted. See `_refresh_clock_skew()`
below for how repeated cheap checks avoid re-probing Firebase every tick.

CAUTION (guide 3.3 caution box) — Gate 4's derived limit must always
respect the lease: effective concurrency is `min(local_derived_limit,
tokens_granted)`. This module only grants tokens; it does not enforce that
minimum anywhere — that enforcement lives wherever Gate 4 is actually
computed (Section 4, throttle_monitor.py). If a future change increases
concurrency without checking a lease from here, the thundering-herd problem
this layer exists to prevent comes right back.

CAUTION (guide 3.4 caution box) — never use local device time for a shared
flag. Every timestamp comparison in this module is anchored to
`_get_server_now_ms()`, never `time.time()`. If you're tempted to add a
"quick" local-time shortcut here, don't — that's exactly how the cooldown
flag ends up honored inconsistently across the fleet (verify with the
guide's 4.4 clock-skew test once Section 4's test harness exists).
"""
import random
import threading
import time

import debug_logger as log
from .firebase_client import (
    _fb_get, _fb_set, _fb_update, _fb_transaction, _fb_server_now_ms,
    get_device_name,
)

# ── Bootstrap defaults (guide 3.2) ──────────────────────────────────────────
# The guide's schema stores quota_tokens_max/quota_refill_rate IN Firebase
# (set once by whoever administers the project, "from Drive's documented
# quota"), not as hardcoded Python constants. These are only the values
# used the very first time a project's Fleet/ tree is initialized —
# init_fleet_quota() never overwrites an existing value.
#
# PENDING: still conservative guesses, not real measurements. Replace with
# Drive's real documented per-100s/per-day quota (guide 2.3 Gate 3 —
# "looked up and hard-coded with a comment linking the source doc"); same
# caveat as calibration.AVG_WORKER_MB_FOOTPRINT_ESTIMATE (also pending).
# Confirmed still in live use, unreplaced, at init_fleet_quota() and
# apply_token_refill()'s fallback paths below.
DEFAULT_QUOTA_TOKENS_MAX  = 1000   # PENDING: real Drive/Firebase quota
DEFAULT_QUOTA_REFILL_RATE = 5      # tokens/sec — PENDING: real measurement

# guide 3.6: "older than 2 x MONITOR_TICK_INTERVAL is treated as dead".
# throttle_monitor.py's real MONITOR_TICK_INTERVAL (=5, throttle_monitor.
# py:288) is passed through explicitly by every real caller in this
# release (see throttle_monitor.py:979's reclaim_stale_leases(project,
# tick_interval=tick_interval) call). DEFAULT_TICK_INTERVAL_SECONDS below
# only backs this module's functions when called standalone/under test,
# not in the real tick loop.
DEFAULT_TICK_INTERVAL_SECONDS = 5
HEARTBEAT_STALE_MULTIPLIER    = 2   # "2 x MONITOR_TICK_INTERVAL" (guide 3.6)

# guide 3.5: resume_delay = base_tick_interval * (1 + random.uniform(0, 0.3))
RESUME_JITTER_MAX_PCT = 0.3

# How often to re-probe Firebase for server time (guide 3.4 wants cooldown
# checks to be "a cheap read, same tick as Gate 0" — re-running the set+get
# round trip in _fb_server_now_ms() every tick would defeat that). This is
# this module's own design choice, not guide-specified: 30s is short enough
# that clock drift within the window is negligible for a cooldown/lease
# window measured in minutes, and long enough that a 5s monitor tick isn't
# paying for a Firebase round trip on every single tick.
CLOCK_SKEW_REFRESH_SECONDS = 30


# ══════════════════════════════════════════════════════════════════════════
# Server-time cache (supports 3.4 and 3.6 — never local device time alone)
# ══════════════════════════════════════════════════════════════════════════
_clock_skew_ms: float = 0.0          # server_now_ms - local_monotonic-ish now
_clock_skew_valid_until = 0.0        # time.monotonic() deadline for the cache
_clock_skew_lock = threading.Lock()


def _refresh_clock_skew(force: bool = False) -> bool:
    """Refreshes the cached (server_time - local_time) offset by probing
    Firebase once (see firebase_client._fb_server_now_ms). Cheap checks
    (is_global_cooldown_active, reclaim_stale_leases) reuse this cached
    offset instead of round-tripping to Firebase every call.

    Returns True if the cache is (now) valid, False if Firebase was
    unreachable and no skew estimate is available at all yet — callers
    must treat False as "cannot verify server time right now" and fail
    toward the SAFE side for whatever they were checking (guide 1.2/4.7
    asymmetry: when in doubt, the cautious/restrictive answer, not the
    permissive one).
    """
    global _clock_skew_ms, _clock_skew_valid_until
    with _clock_skew_lock:
        if not force and time.monotonic() < _clock_skew_valid_until:
            return True
        server_ms = _fb_server_now_ms()
        if server_ms is None:
            log.warning("[Fleet] _refresh_clock_skew: could not obtain server "
                        "time — Firebase unreachable. Cached skew (if any) is "
                        "now considered STALE.")
            _clock_skew_valid_until = 0.0
            return _clock_skew_valid_until > time.monotonic()  # False unless raced
        local_ms = time.time() * 1000.0
        _clock_skew_ms = server_ms - local_ms
        _clock_skew_valid_until = time.monotonic() + CLOCK_SKEW_REFRESH_SECONDS
        log.debug(f"[Fleet] _refresh_clock_skew: server={server_ms:.0f}ms "
                  f"local={local_ms:.0f}ms skew={_clock_skew_ms:+.0f}ms "
                  f"(cache valid {CLOCK_SKEW_REFRESH_SECONDS}s)")
        return True


def _get_server_now_ms():
    """Cheap, cached server-clock 'now' in epoch ms. Refreshes the cache at
    most once every CLOCK_SKEW_REFRESH_SECONDS. Returns None if no skew
    estimate has ever been successfully obtained (Firebase never reachable)
    — callers must not fall back to local wall-clock time in that case
    (guide 3.4/4.7 caution); they must fail toward the safe/restrictive
    answer instead.
    """
    ok = _refresh_clock_skew()
    with _clock_skew_lock:
        if not ok and _clock_skew_valid_until == 0.0 and _clock_skew_ms == 0.0:
            return None
        return time.time() * 1000.0 + _clock_skew_ms


# ══════════════════════════════════════════════════════════════════════════
# 3.2 — Bootstrap (additive; never overwrites an existing value)
# ══════════════════════════════════════════════════════════════════════════

def init_fleet_quota(project: str,
                      quota_tokens_max: int = DEFAULT_QUOTA_TOKENS_MAX,
                      quota_refill_rate: int = DEFAULT_QUOTA_REFILL_RATE) -> None:
    """Idempotent, race-safe bootstrap of Fleet/<project>'s quota fields.
    Safe to call from every server at startup: each field is only ever set
    via a transaction that leaves an existing value untouched, so whichever
    server gets there first "wins" and every later caller (including a
    later restart of the same server) is a no-op.
    """
    def _set_if_absent(path, value):
        _fb_transaction(path, lambda cur: cur if cur is not None else value)

    _set_if_absent(f"Fleet/{project}/quota_tokens_max", quota_tokens_max)
    _set_if_absent(f"Fleet/{project}/quota_refill_rate", quota_refill_rate)
    _set_if_absent(f"Fleet/{project}/quota_tokens", quota_tokens_max)
    log.info(f"[Fleet] init_fleet_quota({project}): ensured quota_tokens_max="
             f"{quota_tokens_max} quota_refill_rate={quota_refill_rate} "
             f"(no-op if already present)")


# ══════════════════════════════════════════════════════════════════════════
# 3.3 — Token lease
# ══════════════════════════════════════════════════════════════════════════

def try_lease(project: str, requested: int) -> int:
    """Returns tokens actually granted (may be less than requested, or 0).

    JUDGMENT CALL: the guide's own pseudocode for this function sets
    `granted = requested` unconditionally, with a comment saying to
    "derive actual granted amount from the transaction delta" — i.e. the
    guide states the requirement but doesn't implement it. Taken literally,
    the guide's snippet would let every caller believe it always got
    everything it asked for, which defeats the entire point of a bounded
    shared pool. This implementation captures the real pre-transaction pool
    size inside the transaction's own update_fn closure (Firebase re-invokes
    update_fn on a detected conflict, so the closure may run more than once;
    the capture always reflects the invocation whose return value was
    actually committed, since it's set again on every retry).
    """
    if requested < 0:
        log.warning(f"[Fleet] try_lease({project}, requested={requested}): "
                     f"negative request treated as 0")
        requested = 0

    captured = {"granted": 0, "pool_before": None}

    def _update_fn(cur):
        pool = cur if cur is not None else DEFAULT_QUOTA_TOKENS_MAX
        pool = max(0, pool)
        grant = min(requested, pool)
        captured["granted"] = grant
        captured["pool_before"] = pool
        return pool - grant

    new_val = _fb_transaction(f"Fleet/{project}/quota_tokens", _update_fn)

    if new_val is None:
        # Transaction failed / Firebase unreachable. Fail-safe: grant
        # nothing rather than assume the request succeeded — guide 1.2/4.7
        # asymmetry, "when in doubt, decrease/deny is the safe direction".
        log.warning(f"[Fleet] try_lease({project}, requested={requested}): "
                    f"transaction unavailable — granting 0 (fail-safe)")
        return 0

    granted = captured["granted"]
    log.debug(f"[Fleet] lease project={project} requested={requested} "
              f"granted={granted} pool_before={captured['pool_before']} "
              f"pool_after={new_val}")

    if granted > 0:
        # Bookkeeping for 3.6's stale-lease reclaim: record how many tokens
        # THIS device currently holds and refresh its heartbeat, so a dead
        # device's outstanding tokens can be identified and folded back.
        device = get_device_name()
        def _lease_update_fn(cur):
            held = (cur.get("tokens", 0) if isinstance(cur, dict) else 0) + granted
            return {"tokens": held, "last_heartbeat": _sv_timestamp()}
        _fb_transaction(f"Fleet/{project}/leases/{device}", _lease_update_fn)

    return granted


def _sv_timestamp():
    """firebase_admin's server-timestamp write sentinel ({'.sv': 'timestamp'}),
    resolved to real epoch ms by the server the instant the write commits.
    Imported lazily (guide's existing convention, Rule 5 — lazy-import
    third-party SDKs inside functions, not at module top level)."""
    # NOTE: firebase_admin's Python `db` module has never exposed a
    # `ServerValue` class (unlike the Node.js/Java Admin SDKs) — see
    # https://github.com/firebase/firebase-admin-python/issues/284.
    # The Realtime Database REST API (which this SDK wraps) still
    # recognises the raw `{".sv": "timestamp"}` sentinel dict as a
    # server-timestamp placeholder, so we write that literal instead of
    # trying to import a class that doesn't exist.
    return {".sv": "timestamp"}


def apply_token_refill(project: str, elapsed_seconds: float,
                        quota_refill_rate: int = None,
                        quota_tokens_max: int = None) -> int:
    """guide 3.2's `quota_refill_rate: tokens/sec added back`. Adds
    `elapsed_seconds * quota_refill_rate` tokens back into the shared pool,
    capped at `quota_tokens_max`. Called automatically now — Section 4's
    throttle_monitor.py owns the tick loop and calls this once per tick
    with that tick's real elapsed_seconds (see throttle_monitor.py:969).

    If quota_refill_rate/quota_tokens_max aren't supplied, reads them from
    Firebase (the guide's schema stores them there, not as Python
    constants); falls back to this module's DEFAULT_* only if neither the
    argument nor the Firebase value is available (e.g. init_fleet_quota()
    was never called for this project).
    """
    if quota_refill_rate is None:
        quota_refill_rate = _fb_get(f"Fleet/{project}/quota_refill_rate")
        if quota_refill_rate is None:
            quota_refill_rate = DEFAULT_QUOTA_REFILL_RATE
    if quota_tokens_max is None:
        quota_tokens_max = _fb_get(f"Fleet/{project}/quota_tokens_max")
        if quota_tokens_max is None:
            quota_tokens_max = DEFAULT_QUOTA_TOKENS_MAX

    refill_amount = max(0.0, elapsed_seconds) * quota_refill_rate

    def _update_fn(cur):
        pool = cur if cur is not None else quota_tokens_max
        return min(quota_tokens_max, pool + refill_amount)

    new_val = _fb_transaction(f"Fleet/{project}/quota_tokens", _update_fn)
    if new_val is None:
        log.warning(f"[Fleet] apply_token_refill({project}): transaction "
                    f"unavailable — pool unchanged")
        return 0
    log.debug(f"[Fleet] apply_token_refill({project}): +{refill_amount:.2f} "
              f"tokens ({elapsed_seconds:.2f}s * {quota_refill_rate}/s), "
              f"pool now {new_val}")
    return new_val


# ══════════════════════════════════════════════════════════════════════════
# 3.4 — Global cooldown broadcast
# ══════════════════════════════════════════════════════════════════════════

def write_global_cooldown(project: str, duration_seconds: float, reason: str = "") -> bool:
    """"When any server sees a 429/503 from Drive or Firebase, it writes
    Fleet/<project>/global_cooldown_until using a server timestamp" (guide
    3.4). See module docstring JUDGMENT CALL for how a *future* server
    timestamp is derived without ever consulting local device time.
    """
    now_ms = _get_server_now_ms()
    if now_ms is None:
        log.warning(f"[Fleet] write_global_cooldown({project}): could not "
                    f"obtain server time — cooldown NOT broadcast (fail-safe "
                    f"would be to assume the worst, but without server time "
                    f"we cannot write a trustworthy expiry either; caller "
                    f"should treat Drive/Firebase as unreachable and back "
                    f"off locally instead)")
        return False
    until_ms = int(now_ms + duration_seconds * 1000)
    device = get_device_name()
    _fb_update(f"Fleet/{project}", {
        "global_cooldown_until": until_ms,
        "global_cooldown_reason": reason,
        "global_cooldown_by": device,
    })
    log.warning(f"[Fleet] Global cooldown broadcast: project={project} "
                f"by={device} duration={duration_seconds:.0f}s "
                f"until={until_ms} reason={reason!r}")
    return True


def is_global_cooldown_active(project: str) -> bool:
    """Cheap read (guide 3.4: "cheap read, same tick as Gate 0"): one
    Firebase GET plus a cached-clock-skew comparison, not a fresh round
    trip every call. Fails toward True (treat as active/cautious) if
    server time cannot be established at all — guide 1.2/4.7 asymmetry:
    when uncertain, the restrictive answer is the safe one.
    """
    until_ms = _fb_get(f"Fleet/{project}/global_cooldown_until")
    if not until_ms:
        return False
    now_ms = _get_server_now_ms()
    if now_ms is None:
        log.warning(f"[Fleet] is_global_cooldown_active({project}): cooldown "
                    f"flag is set ({until_ms}) but server time is unavailable "
                    f"to check expiry — failing toward ACTIVE (cautious side)")
        return True
    active = now_ms < until_ms
    log.debug(f"[Fleet] is_global_cooldown_active({project}): until={until_ms} "
              f"now~={now_ms:.0f} -> {active}")
    return active


# ══════════════════════════════════════════════════════════════════════════
# 3.5 — Jitter on re-increase
# ══════════════════════════════════════════════════════════════════════════

def compute_resume_delay(base_tick_interval: float,
                          jitter_max_pct: float = RESUME_JITTER_MAX_PCT) -> float:
    """guide 3.5, verbatim:
        resume_delay = base_tick_interval * (1 + random.uniform(0, 0.3))
    Applied once, on the first tick after a shared cooldown expires, per
    device — so every server that received the same cooldown signal doesn't
    re-test the limit at the exact same instant (a smaller, faster repeat
    of the thundering-herd problem this whole layer exists to prevent).

    PENDING: this function is fully implemented and unit-tested in
    isolation (tests/test_fleet_section3.py), but is dead code in
    production — confirmed by grep, throttle_monitor.py never calls it.
    The intended call site is the tick where _run_tick() notices a
    cooldown it was honoring has just expired; that check/call does not
    exist yet. Until it's added, a device coming off a shared cooldown
    re-tests its limit immediately rather than with jitter, which is
    exactly the thundering-herd risk this function exists to prevent.
    """
    return base_tick_interval * (1 + random.uniform(0, jitter_max_pct))


# ══════════════════════════════════════════════════════════════════════════
# 3.6 — Heartbeats and stale-lease/metric expiry
# ══════════════════════════════════════════════════════════════════════════

def write_heartbeat(project: str, files_per_hour: float = None,
                     success_rate: float = None) -> None:
    """Writes this device's Fleet/<project>/fleet_metrics/<device> entry
    (guide 3.2 schema) with a server timestamp. Called automatically in
    this release — throttle_monitor.py's _run_tick() calls this once per
    FLEET_UPKEEP_EVERY_N_TICKS ticks (throttle_monitor.py:974).
    """
    device = get_device_name()
    payload = {"last_heartbeat": _sv_timestamp()}
    if files_per_hour is not None:
        payload["files_per_hour"] = files_per_hour
    if success_rate is not None:
        payload["success_rate"] = success_rate
    _fb_update(f"Fleet/{project}/fleet_metrics/{device}", payload)
    log.debug(f"[Fleet] write_heartbeat({project}, device={device}): "
              f"files_per_hour={files_per_hour} success_rate={success_rate}")


def reclaim_stale_leases(project: str,
                          stale_after_seconds: float = None,
                          tick_interval: float = DEFAULT_TICK_INTERVAL_SECONDS):
    """guide 3.6: "Any entry older than 2 x MONITOR_TICK_INTERVAL is treated
    as dead; its tokens are folded back into the pool by whichever server
    notices first (idempotent, safe to race)." Reuses the same "abandoned
    entry" pattern already established by RETRY_WAIT_SECONDS/
    TRANSFER_TIMEOUT (config.py) per the guide's own instruction not to
    invent a second timeout convention for the same idea.

    Returns (reclaimed_devices: list[str], reclaimed_tokens: int).
    Called automatically in this release — throttle_monitor.py's
    _run_tick() calls this once per FLEET_UPKEEP_EVERY_N_TICKS ticks,
    passing the real tick_interval through explicitly
    (throttle_monitor.py:979).

    Idempotence/race-safety: reclaiming a device's lease is a two-step
    transaction — first atomically zero that device's own `leases/<device>`
    entry while capturing what it held, THEN atomically add that captured
    amount back into the shared pool. If two servers race this for the same
    stale device, only the first server's zeroing transaction can observe a
    nonzero token count (the second sees it already zeroed and adds back
    0) — so the pool is credited exactly once no matter how many servers
    notice the same stale entry at once.
    """
    if stale_after_seconds is None:
        stale_after_seconds = HEARTBEAT_STALE_MULTIPLIER * tick_interval

    now_ms = _get_server_now_ms()
    if now_ms is None:
        log.warning(f"[Fleet] reclaim_stale_leases({project}): server time "
                    f"unavailable — skipping this pass rather than guess "
                    f"staleness from local time (guide 3.4/4.7 caution)")
        return [], 0

    leases = _fb_get(f"Fleet/{project}/leases") or {}
    if not isinstance(leases, dict):
        return [], 0

    reclaimed_devices = []
    reclaimed_tokens = 0
    stale_ms = stale_after_seconds * 1000

    for device, entry in leases.items():
        if not isinstance(entry, dict):
            continue
        last_hb = entry.get("last_heartbeat")
        if not isinstance(last_hb, (int, float)):
            continue
        age_ms = now_ms - last_hb
        if age_ms <= stale_ms:
            continue

        tokens = _reclaim_one_lease(project, device)
        if tokens > 0:
            reclaimed_devices.append(device)
            reclaimed_tokens += tokens
            # guide 4B.2 logging standard: "Stale lease reclaim (INFO)" —
            # this is routine self-healing (a device dropped off cleanly or
            # crashed and its tokens are being returned to the pool), not
            # the system actively protecting itself against a live problem,
            # so it belongs at INFO rather than WARNING. (Section 4B audit:
            # this line was WARNING pre-4B; corrected to match the guide.)
            log.info(f"[Fleet] Stale lease reclaimed: project={project} "
                     f"device={device} tokens={tokens} "
                     f"age={age_ms/1000:.0f}s (threshold={stale_after_seconds:.0f}s)")

    return reclaimed_devices, reclaimed_tokens


def _reclaim_one_lease(project: str, device: str) -> int:
    """Zeroes one device's held-token count and returns what it held,
    atomically. See reclaim_stale_leases()'s docstring for why this two-step
    shape (zero-and-capture, then credit the pool) is race-safe."""
    captured = {"tokens": 0}

    def _zero_fn(cur):
        held = cur.get("tokens", 0) if isinstance(cur, dict) else 0
        held = held if isinstance(held, (int, float)) else 0
        captured["tokens"] = held
        if not isinstance(cur, dict):
            return cur
        cur = dict(cur)
        cur["tokens"] = 0
        return cur

    _fb_transaction(f"Fleet/{project}/leases/{device}", _zero_fn)
    tokens = captured["tokens"]
    if tokens > 0:
        quota_tokens_max = _fb_get(f"Fleet/{project}/quota_tokens_max") or DEFAULT_QUOTA_TOKENS_MAX

        def _credit_fn(cur):
            pool = cur if cur is not None else quota_tokens_max
            return min(quota_tokens_max, pool + tokens)

        _fb_transaction(f"Fleet/{project}/quota_tokens", _credit_fn)
    return tokens
