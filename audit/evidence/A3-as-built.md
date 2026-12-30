# A3: as built

Code commit read: 829a7ad (project files unchanged from the A0 baseline). Level: reading, with simple calculations.
Nothing was run. Comments and docstrings were skipped, so this describes code only. Line numbers are from the source files.

## 1. Data flow
Upload (sync_ops): watcher / pending resume / catch-up -> sync_create_file (54) -> SYNC_DISPATCH_POOL, one task per file
-> _upload_file_chunks (216) -> TRANSFER_SEMAPHORE, or LARGE_PAYLOAD_SEMAPHORE for 4+ chunks, one task per chunk
-> read, Drive upload -> one Firebase update publishes inventory, journal and transfer entry (422), after all chunk tasks end.

Download (apply_ops): Firebase listener -> shard queues (stream_bridge) -> journal apply (replay) -> _apply_create_file (317)
-> local inventory saved first (402), staging file -> DOWNLOAD_POOL, one task per file -> _download_file_chunks (674)
-> DOWNLOAD_CHUNK_POOL, one task per chunk (all sizes) -> verify hashes -> rename into place.

Control loop (throttle_monitor._run_tick, every 5 s):
cooldown flag -> gates evaluate -> local target -> try_lease -> clamp -> probe every 12th tick -> resize pools
-> every 6th tick: token refill, heartbeat, reclaim stale leases.

## 2. Threads
| Thread | Count | Does |
|---|---|---|
| ThrottleMonitor | 1 | the control loop; only resizer of the five pools seen |
| SYNC_DISPATCH_POOL, DOWNLOAD_POOL | gate4 each | one file each; blocks until its chunks finish |
| TRANSFER_SEMAPHORE, DOWNLOAD_CHUNK_POOL | gate4 each | chunk transfers |
| LARGE_PAYLOAD_SEMAPHORE | large_target | chunks of large uploads |
| Transfer and journal queues | TRANSFER_QUEUE_WORKERS + 1, each set | merge events, apply journal (can wait 60 s for a parent folder) |
| Janitor | 1, 15 min | reconciliation, cloud cleanup |
| PendingResume, per-project replay and catch-up | at start | resume and rescan |

Despite their names, TRANSFER_SEMAPHORE and LARGE_PAYLOAD_SEMAPHORE are worker pools.

## 3. Shared state
| State | Writers | Readers | Guard |
|---|---|---|---|
| Gate.window, EWMA, last sample time (gate.py 455) | chunk workers, queue workers, monitor probe | monitor evaluate | none |
| Gate.current_limit | monitor | monitor | single writer |
| _gate4_limit | monitor | pool start-up, monitor | _gate4_lock |
| pool limit, task queue | monitor resize; lifecycle close/reopen | workers | pool condition |
| completion history (state.py 565) | file workers | monitor | _completion_lock |
| PROJECT_SYNC_STATE transfer map | queue workers | download workers | PROJECT_SYNC_LOCK |
| Fleet/<project> tokens, leases, cooldown, metrics | every device | every device | Firebase transactions; cooldown and metrics are plain updates |

## 4. Units
| Value | Unit | Used as | Note |
|---|---|---|---|
| admission limit, floor, ceiling | lanes | small-pool target | floor = min(ceiling, logical cores); ceiling = min(cores*4, RAM bound) |
| bandwidth limit, floor, ceiling | megabits/s | min() with lanes (throttle_monitor 813) | mixed units |
| disk_io limit, floor, ceiling | MiB/s | converted to lanes (893-897) | large pool only |
| baseline_mbps_large | MiB/s despite the name | large pool, floor log | min(fresh calibration, bytes / 2700 s) |
| gate latency | ms in window, s from current_p95 | BDP lanes | 64 KB probes and larger transfers share one window |
| fleet quota_tokens | tokens (one per requested lane per tick) | lease | refill 5 per second per device |
| chunk | 10 MiB | BDP divisor | |

## 5. Control loop record
- Input: CPU/RAM headroom, chunk results, Firebase flag and token pool, completed files and bytes.
- Sampling: admission once per completed download; bandwidth and disk per chunk; probe if bandwidth is 60 s stale.
- Staleness: evaluate() judges the same window again each tick; no age limit on samples.
- Decision: 20 samples needed; 2 failures or p95 over 5000 ms halves; else +5% per tick; 3 ticks cooldown.
- Limits: floor and safety ceiling from startup calibration; small share = ceiling - large share (25%).
- Actuator: gate4 sizes four pools; a separate value sizes the large pool.
- Other writers of the actuator: none found by pattern search.
- Explain: decreases are logged with failures and p95; no single line gives all inputs, old and new limit and reason.

## 6. Calculations behind new leads
- F-014: 2 chunks, 1 sent: len = 1, threshold = max(1, 2*0.5) = 1.0, `1 < 1.0` is false, so the file is published.
- F-015: lanes can reach TRANSFER gate4 + DOWNLOAD_CHUNK gate4 + LARGE large_target while the lease granted gate4.
- F-016: a device takes at most `requested` tokens per 5 s and adds 25 per 5 s. With requested <= 25 the pool cannot drain.
- F-017: lanes = T * W / S. For one stream at rate r, W = S / r, so lanes = T / r. The disk limit starts at half the
  measured rate or less and is capped at it, so lanes is about 1 or less unless p95 is well above the median.
- F-018: 1 GiB finished in a 2700 s window gives 1024 / 2700 = 0.38 MiB/s, whatever speed the link had.
- F-003 effect: admission 8 lanes and a bandwidth floor of 40 megabits/s give min(8, 40) = 8, so no back-off.
- F-025: 10 MiB in 5 s is 2 MiB/s; a slower lane always exceeds the latency threshold.

## NOT CHECKED
No code, tests or experiments run. Not read or only searched: watcher, catch_up, inventory, journal, pending, replay,
infra_stream, run_state, the GUI and server scripts. Much of firebase_client and calibration only in part.
Firebase and Drive access rules are not in the repository. No finding here is reproduced.
