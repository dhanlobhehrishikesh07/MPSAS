> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

# Function batch a1-a4-combined

```mermaid
flowchart TD

%% =====================================================================
%% BATCH A1 — apply_ops.py, calibration.py, config.py
%% =====================================================================

  subgraph SG1["A1 · apply_ops.py — pool sizing & folder/move/copy/delete"]
    P1["_initial_download_pool_limit()<br/>line 144<br/>out: initial lane count<br/>⚠ only catches ImportError"]
    P2["resize_download_pool(new_limit)<br/>line 175<br/>in: new_limit → out: new lane count"]
    P3["resize_download_chunk_pool(new_limit)<br/>line 243<br/>in: new_limit → out: new lane count"]
    P4["_apply_create_folder(meta)<br/>line 255<br/>in: op meta → out: None (mkdir + inventory write)<br/>⚠ mkdir failure only logged"]
    P5["_apply_move(item_uuid, meta)<br/>line 914<br/>⚠ inventory/FS can diverge"]
    P6["_apply_copy(item_uuid, meta)<br/>line 961<br/>⚠ folder copy unhandled"]
    P7["_apply_delete(item_uuid, meta)<br/>line 993<br/>⚠ rmtree(ignore_errors=True)"]
  end
  EXT_MOD(["module load"]) --> P1

  subgraph SG2["A1 · apply_ops.py — create/download pipeline"]
    C1["_apply_create_file(meta)<br/>line 315<br/>public CREATE entry point<br/>⚠ timed-out folder wait proceeds anyway"]
    C2["_try_start_apply(file_uuid)<br/>line 288<br/>guard: acquire _APPLYING_UUIDS slot"]
    C3["_apply_create_file_body(meta)<br/>line 376<br/>writes inventory + pre-allocates staging file<br/>⚠ sparse-file pre-allocation"]
    C4["_staging_path(filename)<br/>line 305<br/>appends .mpsas-part suffix"]
    C5(["DOWNLOAD_POOL.submit()"])
    C6["_download_file_chunks(...)<br/>line 640<br/>busiest fn in batch<br/>⚠ 20-min timeout fails silently"]
    C7["download_worker() [nested]<br/>line 745<br/>⚠ hash mismatch → None, no internal retry"]
    C8["_dispatch_chunk() [nested]<br/>line 819<br/>fire-and-forget → chunk_done queue"]
    C9["_write_chunk_with_backoff(chunk)<br/>line 544<br/>⚠ only FileNotFoundError retried"]
    C10["_quarantine_and_retry_corrupted_file()<br/>line 478<br/>⚠ requires caller already hold the guard (unenforced)"]
    C11["_finish_apply(file_uuid)<br/>line 298<br/>releases _APPLYING_UUIDS slot"]
  end
  C1 --> C2 --> C3
  C3 --> C4
  C3 --> C5 --> C6
  C6 --> C4
  C6 --> C7
  C7 --> C8
  C8 -- "chunk_done queue" --> C6
  C7 --> C9
  C6 -- "whole-file hash mismatch" --> C10
  C10 -- "reuses caller's guard" --> C3
  C6 -- "finally" --> C11
  C3 -. "no download thread launched" .-> C11

  subgraph SG3["A1 · calibration.py — baseline sampling"]
    S1["_calibration_blob_mb()<br/>line 179<br/>out: MB size (min 1)"]
    S2["_confidence_met(samples, cv_threshold)<br/>line 194<br/>out: bool — stop trial loop?"]
    S3["_sample_cpu_ram_baseline(window_seconds)<br/>line 366<br/>out: (cpu_pct, mem_pct, ram_available_mb)<br/>⚠ blocks synchronously ~window_seconds"]
    S4["_sample_bandwidth_baseline(...)<br/>line 387<br/>out: medians + raw samples<br/>⚠ bare except per trial"]
    S5["measure_bandwidth_probe()<br/>line 497<br/>out: (ok, latency_ms), lightweight keepalive"]
    S6["_sample_large_payload_baseline(...)<br/>line 563<br/>out: ([],[]) on failure<br/>⚠ empty ≠ zero speed"]
    S7["_sample_disk_baseline(...)<br/>line 700<br/>out: median write/read MB/s<br/>⚠ fails safe to (0.0,[],0.0)"]
    S8["_fleet_cooldown_active(project)<br/>line 336<br/>⚠ real caller never passes project → always False today"]
  end
  S1 -- "default blob size" --> S4
  S4 --> S2
  S6 --> S2
  S7 --> S2

  subgraph SG4["A1 · calibration.py derivation/ceilings/orchestration + config.py"]
    D1["run_startup_calibration(project, largest_expected_file_mb)<br/>line 826<br/>orchestrates entire startup pass<br/>⚠ project & largest_expected_file_mb are dead params in prod"]
    D2["derive_floor(samples, ceiling, decrease_factor, invariant)<br/>line 210<br/>out: floor value"]
    D3["derive_bootstrap_p95_seconds(rate_samples, probe_mb)<br/>line 261<br/>out: p95 seconds (0.0 if unusable)"]
    D4["derive_large_payload_baseline(up_samples, down_samples)<br/>line 670<br/>out: bottleneck median, or None"]
    D5["compute_admission_ceiling(ram_available_mb, ...)<br/>line 778<br/>out: max admitted workers"]
    D6["compute_bandwidth_ceiling(up_mbps, down_mbps)<br/>line 791<br/>out: min(up,down) or 0.0"]
    D7["compute_disk_ceiling(free_mb, write_mbps, ...)<br/>line 800<br/>out: 0.0 if free below reserve, else write_mbps"]
    D8["_derive_fleet_pool_key()<br/>config.py line 39<br/>out: fleet pool key string<br/>runs once at import"]
    D9["is_huge_payload(chunk_count)<br/>config.py line 139<br/>out: bool, chunk_count ≥ 4.0"]
  end
  D1 --> D2
  D1 --> D3
  D1 --> D5
  D1 --> D6
  D1 --> D7
  D4 --> D2
  D6 -.-> D4
  D1 -- "calls into SG3 sampling fns" --> S3
  D1 -- "calls into SG3 sampling fns" --> S4
  D1 -- "calls into SG3 sampling fns" --> S6
  D1 -- "calls into SG3 sampling fns" --> S7
  D1 -- "calls into SG3 sampling fns" --> S8

%% =====================================================================
%% BATCH A2 — drive_client.py, firebase_client.py, fleet_client.py
%% =====================================================================

  subgraph SG5["A2 · drive_client.py"]
    DR1["get_drive_service()<br/>line 25<br/>out: Drive v3 client or None<br/>⚠ None return, every caller must handle"]
    DR2["drive_upload_chunk(bytes)<br/>line 89<br/>out: gdrive_id or None<br/>⚠ fragile 'EOF'/'timed out' string-match retry classifier"]
    DR3["drive_download_chunk(gdrive_id)<br/>line 181<br/>out: bytes or None<br/>⚠ silent fall-through after exhausted retries"]
    DR4["drive_delete_file(gdrive_id)<br/>line 271<br/>out: None<br/>⚠ NO retry logic at all — can leak blobs"]
  end
  DR1 --> DR2
  DR1 --> DR3
  DR1 --> DR4

  subgraph SG6["A2 · firebase_client.py — core primitives"]
    FB1["init_firebase(key_path)<br/>line 48<br/>out: bool, sets _firebase_ready<br/>⚠ 2nd call w/ different key is a no-op"]
    FB2["firebase_status()<br/>line 91<br/>out: 'CONNECTED' / 'OFFLINE...' string"]
    FB3["_fb_ref(path)<br/>line 102<br/>out: db ref or None<br/>⚠ silent None if not ready"]
    FB4["_fb_set(path, data)<br/>line 115<br/>⚠ failure logged, not returned"]
    FB5["_fb_update(path, data)<br/>line 131<br/>⚠ failure logged, not returned"]
    FB6["_fb_push(path, data)<br/>line 147<br/>⚠ new key not returned to caller"]
    FB7["_fb_delete(path)<br/>line 165<br/>⚠ failure logged, not returned"]
    FB8["_fb_transaction(path, update_fn)<br/>line 181<br/>out: new value or None<br/>⚠ the one helper that DOES need a None check"]
    FB9["_fb_get(path)<br/>line 215<br/>out: value or None<br/>⚠ None overloaded: missing/unreachable/failed"]
    FB10["_summarize_payload(data)<br/>line 32<br/>out: log-safe short string"]
    FB11["_fb_server_now_ms()<br/>line 258<br/>out: epoch ms or None<br/>⚠ real network round trip, don't call every tick"]
  end
  FB1 -- "sets _firebase_ready" --> FB3
  FB3 --> FB4
  FB3 --> FB5
  FB3 --> FB6
  FB3 --> FB7
  FB3 --> FB8
  FB3 --> FB9
  FB10 --> FB4
  FB10 --> FB5
  FB10 --> FB6
  FB4 -- "SET sentinel" --> FB11
  FB9 -- "GET readback" --> FB11
  FB1 -.-> FB2

  subgraph SG7["A2 · firebase_client.py — device identity/validation"]
    ID1["get_device_name()<br/>line 297<br/>out: '&lt;hostname&gt;_&lt;APP_DIR&gt;', cached<br/>⚠ cache never refreshes if hostname changes"]
    ID2["_is_valid_server_name(name)<br/>line 315<br/>out: bool"]
  end

  subgraph SG8["A2 · fleet_client.py — clock sync & quota bootstrap"]
    CQ1["_refresh_clock_skew(force)<br/>line 181<br/>caches (server-local) offset, 30s TTL"]
    CQ2["_get_server_now_ms()<br/>line 214<br/>out: cached server-now or None<br/>⚠ 'never obtained' vs 'skew=0.0' conflated"]
    CQ3["init_fleet_quota(project)<br/>line 233<br/>idempotent set-only-if-absent bootstrap<br/>⚠ uses placeholder DEFAULT_QUOTA_* fallbacks"]
    CQ4["_set_if_absent(field, value) [nested]<br/>line 242<br/>write only if current is None"]
  end
  CQ1 --> CQ2
  CQ1 -- "probes" --> FB11
  CQ3 --> CQ4
  CQ4 -- "×3 fields" --> FB8

  subgraph SG9["A2 · fleet_client.py — token leasing"]
    TL1["try_lease(project, requested)<br/>line 257<br/>out: granted tokens (0..requested)<br/>⚠ negative requested silently coerced to 0"]
    TL2["_update_fn(pool) [nested in try_lease]<br/>line 279<br/>grant = min(requested, pool)"]
    TL3["_lease_update_fn(granted) [nested in try_lease]<br/>line 307<br/>⚠ only runs when granted&gt;0 — 0-grant skips heartbeat"]
    TL4["_sv_timestamp()<br/>line 315<br/>out: {'.sv':'timestamp'} sentinel"]
    TL5["apply_token_refill(project, elapsed_seconds)<br/>line 330<br/>out: new pool value<br/>⚠ returns 0 on failure — indistinguishable from real 0"]
    TL6["_update_fn(refill) [nested in apply_token_refill]<br/>line 356<br/>⚠ same name as TL2's nested fn, different closure"]
  end
  TL1 --> TL2
  TL2 -- "via _fb_transaction (pool)" --> FB8
  TL1 --> TL3
  TL3 -- "via _fb_transaction (lease)" --> FB8
  TL3 --> TL4
  TL1 --> ID1
  TL5 --> TL6
  TL6 -- "via _fb_transaction" --> FB8

  subgraph SG10["A2 · fleet_client.py — cooldown, heartbeat & stale-lease reclaim"]
    CH1["write_global_cooldown(project, duration_seconds)<br/>line 375<br/>out: bool broadcast?<br/>⚠ returns False (no write) if server time unavailable"]
    CH2["is_global_cooldown_active(project)<br/>line 403<br/>out: bool<br/>⚠ fails toward True (conservative) on skew failure"]
    CH3["compute_resume_delay(base, jitter_max_pct)<br/>line 429<br/>out: jittered delay<br/>⚠ CONFIRMED DEAD CODE — never called in prod"]
    CH4["write_heartbeat(project, files_per_hour, success_rate)<br/>line 454<br/>writes fleet_metrics/&lt;device&gt;"]
    CH5["reclaim_stale_leases(project, stale_after_seconds)<br/>line 472<br/>out: (reclaimed_devices, reclaimed_tokens)<br/>⚠ skips whole pass if server time unavailable"]
    CH6["_reclaim_one_lease(project, device)<br/>line 542<br/>⚠ crash between zero+credit can lose tokens (narrow window)"]
    CH7["_zero_fn(device) [nested]<br/>line 548<br/>captures held tokens, zeroes entry"]
    CH8["_credit_fn(tokens) [nested]<br/>line 563<br/>credits tokens back into pool"]
  end
  CH1 --> CQ2
  CH1 --> ID1
  CH2 --> CQ2
  CH4 --> TL4
  CH4 --> ID1
  CH5 --> CQ2
  CH5 --> CH6
  CH6 --> CH7
  CH6 --> CH8
  CH7 -- "via _fb_transaction" --> FB8
  CH8 -- "via _fb_transaction" --> FB8
  EXT_TESTS(["tests/test_fleet_section3.py — ONLY caller"]) -.-> CH3

%% =====================================================================
%% BATCH A3 — gate.py, indexed_store.py, infra_stream.py
%% =====================================================================

  subgraph SG11["A3 · gate.py — AIMD Gate class + module helpers"]
    G1["_percentile(samples, pct)<br/>line 66<br/>out: nearest-rank percentile<br/>⚠ returns 0.0 on empty input, not None/raise"]
    G2["rate_to_bytes_per_sec(rate_value, unit)<br/>line 118<br/>out: bytes/sec<br/>⚠ raises on bad unit, but returns 0.0 on negative/None rate"]
    G3["bdp_lanes(throughput_Bps, p95_s, bytes_per_chunk)<br/>line 190<br/>THE lane-count formula<br/>⚠ returns 0.0 (never raises) on bad input — masks sensor glitches"]
    G4["Gate.__init__(name, floor, ceiling, ...)<br/>line 300<br/>⚠ silently clamps inverted floor&gt;ceiling"]
    G5["Gate.seed_bootstrap(p95_latency_seconds)<br/>line 381<br/>one-time cold-start seed"]
    G6["Gate.record_sample(ok, latency_ms)<br/>line 455<br/>updates rolling window + live EWMA"]
    G7["Gate.evaluate()<br/>line 484<br/>AIMD decision, called every tick<br/>out: current_limit<br/>⚠ can hold steady many ticks if traffic sparse"]
    G8["Gate.current_p95_latency_seconds()<br/>line 410<br/>out: blended bootstrap→live p95 estimate<br/>the ONE sanctioned p95 read path"]
    G9["Gate.in_decrease_state()<br/>line 537<br/>out: bool, last evaluate() outcome"]
  end
  G4 --> G5
  G4 --> G6
  G4 --> G7
  G6 --> G8
  G5 --> G8
  G7 -- "uses" --> G1
  G7 -- "sets p95_latency_ms, _last_evaluate_was_decrease" --> G8
  G7 -- "sets _last_evaluate_was_decrease" --> G9

  subgraph SG12["A3 · indexed_store.py — IndexedDict class"]
    IX1["__init__(key_fn, index, lock)<br/>line 55<br/>stores injected key_fn/shared index/shared lock"]
    IX2["_index_key(record)<br/>line 69<br/>out: key or None<br/>⚠ swallows ALL exceptions from key_fn silently"]
    IX3["__setitem__(uid, value)<br/>line 75<br/>evict old index entry → write → add new index entry<br/>⚠ depends on 'never mutate in place' convention"]
    IX4["__delitem__(uid)<br/>line 87<br/>delete → evict old index entry<br/>⚠ raises KeyError if uid absent, unlike pop()"]
    IX5["pop(uid, default)<br/>line 96<br/>lookup → dict.pop → evict old index entry"]
    IX6["setdefault(uid, default)<br/>line 106<br/>⚠ relies on lock being an RE-ENTRANT RLock"]
    IX7["update(*args, **kwargs)<br/>line 114<br/>⚠ materializes full input dict first"]
    IX8["clear()<br/>line 120<br/>del self[uid] one at a time, not bulk dict.clear()"]
    IX9["get_or_create(lookup_key, factory)<br/>line 125<br/>atomic find-or-create under one lock hold<br/>⚠ factory must NOT re-acquire this lock"]
  end
  IX2 --> IX3
  IX2 --> IX4
  IX2 --> IX5
  IX2 --> IX9
  IX6 -- "delegates to" --> IX3
  IX7 -- "per item, delegates to" --> IX3
  IX8 -- "per key, calls" --> IX4

  subgraph SG13["A3 · infra_stream.py — Firebase listener & event merge"]
    IE1["_handle_infra_event(event, firebase_path)<br/>line 29<br/>THE single listener callback for all 3 infra streams<br/>⚠ bare except swallows any handler error"]
    IE2["_merge_presence_event(key, event)<br/>line 55<br/>merges registered/online list deltas<br/>⚠ mutates state[key] list in place"]
    IE3["_merge_projects_event(event)<br/>line 79<br/>merges Projects delta into LIVE_STATE<br/>⚠ deep-field update dropped if top-level entry missing"]
    IE4["_recalc_offline()<br/>line 22<br/>out: recomputes LIVE_STATE['offline']<br/>⚠ O(n) full recompute, no lock"]
    IE5["_ensure_project_local_folders()<br/>line 102<br/>mkdir per known project<br/>⚠ snapshot iteration, per-project mkdir failure doesn't stop loop"]
    IE6["start_infrastructure_stream(server_name)<br/>line 113<br/>subscribes to 3 Firebase paths via ref.listen()<br/>⚠ partial subscription possible (2 of 3 live)"]
    IE7["stop_all_streams()<br/>line 130<br/>closes listeners, clears _active_listeners IN PLACE<br/>⚠ must mutate, never rebind (shared w/ stream_bridge.py)"]
  end
  IE1 -- "dispatches by firebase_path" --> IE2
  IE1 -- "dispatches by firebase_path" --> IE3
  IE1 --> IE4
  IE1 --> IE5
  IE2 -- "for registered/online events" --> IE4
  IE3 -- "feeds" --> IE5
  IE6 -- "registers callback" --> IE1
  IE2 -- "validates via" --> ID2
  EXT_STREAMBRIDGE(["stream_bridge.py — batch A7"]) -.-> IE7

  subgraph SG14["A3 · infra_stream.py — server/project registration & status"]
    IR1["ensure_dirs()<br/>line 160<br/>mkdir SERVER_DIR + APP_DIR/logs<br/>⚠ NO error handling at all"]
    IR2["register_server(name)<br/>line 166<br/>writes Registered_Server_Locations/&lt;name&gt;<br/>⚠ error returned as plain string, not exception/bool"]
    IR3["mark_online(name)<br/>line 182<br/>sets Online_Servers_Activated/&lt;name&gt; status<br/>⚠ no name validation"]
    IR4["mark_offline(name)<br/>line 190<br/>DELETES the node (no offline timestamp kept)<br/>⚠ no name validation"]
    IR5["get_status_snapshot()<br/>line 195<br/>assembles registered/online/offline + status dict<br/>⚠ not a fully atomic snapshot across fields"]
    IR6["read_projects()<br/>line 212<br/>out: [id,name] pairs<br/>⚠ silently drops non-dict project entries"]
    IR7["register_project(name)<br/>line 220<br/>creates project, assigns sequential id<br/>⚠ duplicate check against LOCAL cache, not fresh Firebase read — race risk"]
    IR8["get_project_dir(project_name)<br/>line 242<br/>out: SERVER_DIR/&lt;project&gt; path, no existence check"]
  end
  IR2 --> IR1
  IR7 --> IR1
  IR5 --> IR6
  IR7 -- "uses" --> IR6
  IR7 -- "device identity" --> ID1
  IR7 -- "atomic multi-path write via _fb_ref('/').update()" --> FB3
  IR2 -- "full overwrite" --> FB4
  IR3 --> FB4
  IR4 --> FB7
  IR5 --> FB2
  IR7 -- "new project flows back through" --> IE3
  EXT_SETUP(["setup.py / GUI first run — Track C/D"]) --> IR2

%% =====================================================================
%% BATCH A4 — inventory.py, janitor.py
%% =====================================================================

  subgraph SG15["A4 · inventory.py — path helpers & per-project locking"]
    PL1["inventory_path(project)<br/>line 39<br/>out: 'ProjectSync/&lt;project&gt;/inventory' (Firebase path)"]
    PL2["local_inventory_path(project)<br/>line 43<br/>out: SERVER_DIR/&lt;project&gt;/.inventory_cache.json"]
    PL3["_project_lock(project)<br/>line 75<br/>lazily creates/returns per-project RLock<br/>⚠ subtle double-checked-locking, easy to break"]
    PL4["_make_indexed_type(project, item_type)<br/>line 88<br/>out: one IndexedDict 'smart shelf'"]
  end
  PL3 --> PL4
  PL4 -- "constructs" --> IX1

  subgraph SG16["A4 · inventory.py — RAM-first load & async flush-to-disk pipeline"]
    FL1["find_uuid_by_name(project, type, parent_id, name)<br/>line 98<br/>O(1) reverse lookup via _name_index"]
    FL2["_load_inventory_from_disk(project)<br/>line 105<br/>⚠ corrupted cache → silently starts fresh"]
    FL3["get_local_inventory(project)<br/>line 124<br/>THE central accessor — RAM-first, cold-loads once<br/>⚠ meta-lock closes a real prior race"]
    FL4["_ensure_flush_thread_running()<br/>line 195<br/>lazily starts single 'InventoryFlusher' daemon thread"]
    FL5["_flush_loop()<br/>line 207<br/>the 'librarian' thread body, infinite loop, debounced 2s<br/>⚠ no exit condition; unhandled exception could kill it silently"]
    FL6["_snapshot_inventory(project)<br/>line 234<br/>freezes plain-dict copy under project lock<br/>fixes prior 'dict changed size during iteration'"]
    FL7["_flush_one(project)<br/>line 249<br/>writes JSON to disk<br/>⚠ failure re-queues forever, no backoff/give-up"]
    FL8["flush_inventory_now(project, timeout)<br/>line 270<br/>synchronous blocking flush<br/>⚠ timeout param accepted but never used"]
    FL9["_flush_all_on_exit()<br/>line 280<br/>atexit best-effort durability net<br/>⚠ only fires on normal exit, not SIGKILL"]
    FL10["save_local_inventory(project)<br/>line 290<br/>updates RAM, marks dirty, enqueues flush<br/>⚠ returns before disk write — 'save' ≠ durable yet"]
  end
  FL1 --> FL3
  FL3 --> FL2
  FL3 --> PL4
  FL3 --> PL3
  FL10 --> FL4
  FL4 -- "starts" --> FL5
  FL10 -- "enqueues project" --> FL5
  FL5 --> FL7
  FL6 --> PL3
  FL7 --> FL6
  FL8 --> FL7
  FL9 --> FL7
  FL2 --> PL2
  FL7 --> PL2

  subgraph SG17["A4 · inventory.py — CRUD, path resolution & recursive delete support"]
    CR1["add_to_inventory(project, item_uuid, meta)<br/>line 301<br/>⚠ local write + Firebase write NOT atomic together"]
    CR2["remove_from_inventory(project, item_uuid)<br/>line 315<br/>⚠ same local/Firebase non-atomicity as add"]
    CR3["get_inventory_item(project, item_uuid)<br/>line 328<br/>out: metadata or None<br/>⚠ 'or' chain mis-treats falsy-but-present {} as not-found"]
    CR4["uuid_to_local_path(project, item_uuid)<br/>line 336<br/>public entry point, delegates to CR5"]
    CR5["_uuid_to_local_path_from_inv(inv, item_uuid)<br/>line 344<br/>walks parent_id chain to build Path<br/>⚠ cycle/missing-parent → silently TRUNCATED path, not failure"]
    CR6["find_children_uuids(project, folder_uuid)<br/>line 375<br/>scans merged files+folders snapshot<br/>⚠ {**files,**folders} could let a same-uuid collision silently overwrite"]
    CR7["uuid_to_local_path_from_meta(project, item_uuid, meta)<br/>line 388<br/>resolves path for not-yet-saved item<br/>⚠ same truncation caveat as CR5"]
    CR8["_get_or_create_folder_uuid(project, parent_id, name)<br/>line 415<br/>atomic find-or-create via shelf.get_or_create()<br/>closes a real prior duplicate-folder race"]
    CR9["_factory() [nested in CR8]<br/>line 428<br/>builds new folder uuid+metadata<br/>⚠ must never acquire the shelf's own lock"]
    CR10["_collect_recursive_uuids(project, folder_uuid)<br/>line 452<br/>recursively collects folder + all descendants<br/>⚠ NO cycle/depth guard — can stack-overflow if a cycle exists"]
  end
  CR1 --> FL3
  CR1 --> FL10
  CR2 --> FL3
  CR2 --> FL10
  CR4 --> CR5
  CR6 --> CR10
  CR8 --> CR9
  CR8 --> FL10
  CR8 -- "atomic find-or-create" --> IX9
  CR10 --> CR6
  CR1 --> FB4
  CR2 --> FB7
  CR8 --> FB4

  subgraph SG18["A4 · janitor.py — periodic per-project maintenance"]
    JN1["run_janitor(project)<br/>line 39<br/>reap → reconcile → process ≤500 transfer entries → prune<br/>⚠ each stage isolated; a persistently-failing stage silently never progresses"]
    JN2["_janitor_process_entry(project, entry, service)<br/>line 90<br/>per Transfer-index entry: timeout→FAILED, or consensus-check→cleanup<br/>⚠ consensus check misses late-joining servers"]
    JN3["_prune_journal(project)<br/>line 170<br/>computes provably-safe min_safe gsid, deletes older Journal entries<br/>⚠ ONE missing publisher blocks the ENTIRE prune cycle"]
  end
  JN1 --> JN2
  JN1 --> JN3
  JN2 -- "calls" --> DR1
  JN2 -- "calls" --> DR4
  JN2 -- "calls" --> FB7
  JN2 -- "calls" --> ID1
  JN3 -- "calls" --> FB9
  JN3 -- "calls" --> FB7

%% =====================================================================
%% CROSS-BATCH CONNECTIONS (A1 ↔ A2 ↔ A3 ↔ A4) — previously drawn as
%% "external" stubs pointing OUT of each batch; now real edges since
%% every target function is inside this same A1–A4 diagram.
%% =====================================================================

  P4 --> FL3
  P4 --> FL10
  P5 --> FL3
  P5 --> FL10
  P6 --> FL3
  P6 --> FL10
  P7 --> FL3
  P7 --> FL10
  P7 -. "per collected uuid (via _collect_recursive_uuids/find_children_uuids)" .-> IX5

  S4 --> DR2
  S4 --> DR3
  S4 -- "cleanup" --> DR4
  S5 --> DR2
  S5 --> DR3
  S5 -- "cleanup" --> DR4
  S6 --> DR2
  S6 --> DR3
  S6 -- "cleanup" --> DR4
  S8 -. "forwards to (real caller never passes project → dead path today)" .-> CH2
  C7 --> DR3

  D1 --> G4
  D3 -- "seeds" --> G5
  D3 -- "via rate_to_bytes_per_sec()" --> G2
  D8 -. "used as default pool id across fleet_client.py (module const)" .-> CQ3

  P5 --> CR4
  P6 --> CR4
  P7 --> CR4
  C3 --> CR7
  P7 --> CR10

%% =====================================================================
%% EXTERNAL DEPENDENCIES — outside A1–A4 scope (not yet analyzed/drawn).
%% Consolidated to one node per external file so the same file isn't
%% represented twice under two different names (a duplication the
%% earlier 4 separate diagram files had).
%% =====================================================================

  EXT_TM(["throttle_monitor.py<br/>— not yet analyzed (likely batch A6/A9 area)"])
  EXT_STATE(["state.py<br/>— not yet analyzed (batch A6)"])
  EXT_SO(["sync_ops.py<br/>— not yet analyzed"])
  EXT_JOURNAL(["journal.py<br/>— batch A5 (text done, not yet visualized)"])
  EXT_RECON(["reconciliation.py<br/>— batch A5 (text done, not yet visualized)"])

  EXT_TM -- "every tick: resize_download_pool" --> P2
  EXT_TM -- "every tick: resize_download_chunk_pool" --> P3
  EXT_TM -- "_fire_bandwidth_probe()" --> S5
  EXT_TM -- "_select_active_baseline()" --> D9
  EXT_TM -- "start_monitor(), every server start" --> CQ3
  EXT_TM -- "every tick: try_lease()" --> TL1
  EXT_TM -- "once/tick, real elapsed_seconds: apply_token_refill()" --> TL5
  EXT_TM -. "on 429/503 observed: write_global_cooldown()" .-> CH1
  EXT_TM -- "every tick: is_global_cooldown_active()" --> CH2
  EXT_TM -- "every FLEET_UPKEEP_EVERY_N_TICKS: write_heartbeat()" --> CH4
  EXT_TM -- "every FLEET_UPKEEP_EVERY_N_TICKS: reclaim_stale_leases()" --> CH5
  EXT_TM -- "every tick: Gate.evaluate()" --> G7
  EXT_TM -- "combines Gate.current_p95_latency_seconds() with" --> G8
  EXT_TM --> G3
  EXT_TM -- "_derive_small_pool_target(), Section 7C: in_decrease_state()" --> G9

  P4 --> EXT_STATE
  P5 --> EXT_STATE
  P7 --> EXT_STATE
  C7 -- "report_chunk_result() — bandwidth leg" --> EXT_STATE
  C9 -- "report_chunk_result() — disk_io leg" --> EXT_STATE
  EXT_STATE -- "_adjust_velocity() → Gate.record_sample()" --> G6
  EXT_STATE -. "_fire_gui_update()" .-> IE1
  EXT_STATE -. "_reap_stale_sender_marks()" .-> JN1

  EXT_SO -- "real chunk upload" --> DR2
  D9 --- EXT_SO

  JN1 -- "calls" --> EXT_RECON
  JN3 -- "calls: publish_safe_checkpoint()" --> EXT_JOURNAL
  IE7 -. "shared _active_listeners, flushes on stop" .-> EXT_JOURNAL
```
