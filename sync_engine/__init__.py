"""
sync_engine
─────────────
One Click Server – Phase 2 Business Logic (modularized).

This package is a drop-in replacement for the old monolithic core.py
(2,480 lines / 116 defs). It's organized into 16 focused modules across 5
dependency layers (L0 Foundation -> L1 Shared state/clients -> L2 Indexes ->
L3 Operations -> L4 Orchestration); see MODULARIZATION.md at the project
root for the full rationale and layering rule.

This __init__.py is the "facade" described in that doc: it re-exports the
same public surface the rest of the app (gui.py, threads.py, main.py, ...)
already relies on, so `import sync_engine as core` — or the core.py shim
one level up — keeps working unchanged.
"""

# ── L0 ───────────────────────────────────────────────────────────────────
from .config import (
    APP_DIR, SERVER_DIR, FIREBASE_KEY, FIREBASE_URL, CLIENT_SECRETS,
    TOKEN_FILE, DRIVE_FOLDER_ID, CHUNK_SIZE, TRANSFER_TIMEOUT,
    CPU_CORES, LOGICAL_CORES, DYNAMIC_MAX_LANES, GATE_NAMES, FLEET_POOL_KEY,
)
from .utils import _now, _now_ts, _sha256, _get_system_headroom
# MultiGate Section 1 (Design Principles & Gate Contract) — additive only.
# GateSpec/GATE_TABLE are still declared but not consumed anywhere (confirmed
# by grep, not by this comment) — see Phase 4 item 11 of the outstanding
# work list. DYNAMIC_MAX_LANES above is now only the startup value: once
# start_monitor() runs (see below — wired into threads.py by default),
# throttle_monitor.py resizes TRANSFER_SEMAPHORE every tick via
# state.resize_transfer_semaphore(get_gate4_limit()), so the live
# concurrency source is Gate 4's derived value, not this constant.
from .gate import Gate, GateSpec, GATE_TABLE

# ── L1 ───────────────────────────────────────────────────────────────────
from .state import (
    LIVE_STATE, PROJECT_SYNC_STATE, PROJECT_SYNC_LOCK,
    set_gui_root, set_gui_callback,
    LOCAL_GATES, initialize_local_gates,
    resize_transfer_semaphore, report_chunk_result,
    record_file_completed, get_recent_completions,
)
# MultiGate Section 4A (Integration & Safety Net).
# throttle_monitor's start_monitor() IS called by default now — see
# threads.py:81 (core.start_monitor(core.FLEET_POOL_KEY), unconditional
# on every server start). Calibration, the three local AIMD gates, and
# the Section 3 fleet-lease/heartbeat calls below are therefore all live
# in this release, not just landed-and-inert.
from .throttle_monitor import (
    start_monitor, stop_monitor, get_gate4_limit,
    check_throughput_floor, check_mbps_floor,
    MONITOR_TICK_INTERVAL, BASELINE_FILES_PER_HOUR,
)
# MultiGate Section 2 (Per-Device Gates & Calibration).
# run_startup_calibration IS called by default now, via
# state.initialize_local_gates() <- throttle_monitor.start_monitor() <-
# threads.py:81. See state.py's initialize_local_gates() docstring.
from .calibration import run_startup_calibration
from .firebase_client import (
    init_firebase, firebase_status, get_device_name,
    _fb_ref, _fb_set, _fb_update, _fb_push, _fb_delete, _fb_get,
    _fb_transaction, _fb_server_now_ms,
)
# MultiGate Section 3 (Fleet Coordination Layer). throttle_monitor.py now
# calls several of these automatically every tick (init_fleet_quota,
# is_global_cooldown_active, try_lease, apply_token_refill, write_heartbeat,
# reclaim_stale_leases) — live as of Section 4's default wiring into
# threads.py. See sync_engine/fleet_client.py.
from .fleet_client import (
    init_fleet_quota, try_lease, apply_token_refill,
    write_global_cooldown, is_global_cooldown_active,
    compute_resume_delay, write_heartbeat, reclaim_stale_leases,
)
from .drive_client import (
    get_drive_service, drive_upload_chunk, drive_download_chunk, drive_delete_file,
)

# ── L2 ───────────────────────────────────────────────────────────────────
from .inventory import (
    inventory_path, local_inventory_path, get_local_inventory,
    save_local_inventory, add_to_inventory, remove_from_inventory,
    get_inventory_item, uuid_to_local_path, find_children_uuids,
)
from .journal import journal_path, checkpoint_path, write_journal_entry, get_checkpoint, set_checkpoint
from .transfer import transfer_path, init_transfer_entry, update_transfer_chunk, mark_transfer_server_done

# ── L3 ───────────────────────────────────────────────────────────────────
from .sync_ops import sync_create_file, sync_create_folder, sync_copy, sync_move, sync_delete
from .apply_ops import _apply_create_file, _apply_move, _apply_copy, _apply_delete
from .replay import replay_journal, _apply_journal_entry

# ── L4 ───────────────────────────────────────────────────────────────────
from .watcher import start_project_watcher, stop_project_watchers
from .infra_stream import (
    register_server, mark_online, mark_offline, get_status_snapshot,
    register_project, read_projects, get_project_dir, ensure_dirs,
    start_infrastructure_stream, stop_all_streams,
    close_listeners, flush_dirty_checkpoints,
)
from .stream_bridge import subscribe_project_streams
# Task 6A: ordered close/drain/reopen of the five pools, and the local
# engine settings (drain deadline, stall guard). Used by threads.py.
from .lifecycle import (
    reopen_pools, close_top_level_pools, drain_top_level, hard_stage, close_all_pools,
)
from .engine_settings import (
    load as load_engine_settings, save as save_engine_settings, resolve_drain, resolve_catch_up,
)
# Task 6B: pending desk (saved at stop, loaded at start) and its resume.
from .pending import load_pending, save_pending, pending_count
from .pending_resume import resume_pending
# Task 6C: run marker (clean-stop detection, scan watermark), start-up catch-up scan.
from .run_state import begin_run, end_run
from .catch_up import run_catch_up, run_recovery_reconciliation
from .reconciliation import run_reconciliation
from .janitor import run_janitor

__all__ = [
    "APP_DIR", "SERVER_DIR", "FIREBASE_KEY", "FIREBASE_URL", "CLIENT_SECRETS",
    "TOKEN_FILE", "DRIVE_FOLDER_ID", "CHUNK_SIZE", "TRANSFER_TIMEOUT",
    "CPU_CORES", "LOGICAL_CORES", "DYNAMIC_MAX_LANES", "GATE_NAMES",
    "FLEET_POOL_KEY",
    "Gate", "GateSpec", "GATE_TABLE",
    "_now", "_now_ts", "_sha256", "_get_system_headroom",
    "LIVE_STATE", "PROJECT_SYNC_STATE", "PROJECT_SYNC_LOCK",
    "set_gui_root", "set_gui_callback",
    "LOCAL_GATES", "initialize_local_gates", "run_startup_calibration",
    "resize_transfer_semaphore", "report_chunk_result",
    "record_file_completed", "get_recent_completions",
    "start_monitor", "stop_monitor", "get_gate4_limit",
    "check_throughput_floor", "check_mbps_floor",
    "MONITOR_TICK_INTERVAL", "BASELINE_FILES_PER_HOUR",
    "init_firebase", "firebase_status", "get_device_name",
    "_fb_ref", "_fb_set", "_fb_update", "_fb_push", "_fb_delete", "_fb_get",
    "_fb_transaction", "_fb_server_now_ms",
    "init_fleet_quota", "try_lease", "apply_token_refill",
    "write_global_cooldown", "is_global_cooldown_active",
    "compute_resume_delay", "write_heartbeat", "reclaim_stale_leases",
    "get_drive_service", "drive_upload_chunk", "drive_download_chunk", "drive_delete_file",
    "inventory_path", "local_inventory_path", "get_local_inventory",
    "save_local_inventory", "add_to_inventory", "remove_from_inventory",
    "get_inventory_item", "uuid_to_local_path", "find_children_uuids",
    "journal_path", "checkpoint_path", "write_journal_entry", "get_checkpoint", "set_checkpoint",
    "transfer_path", "init_transfer_entry", "update_transfer_chunk", "mark_transfer_server_done",
    "sync_create_file", "sync_create_folder", "sync_copy", "sync_move", "sync_delete",
    "_apply_create_file", "_apply_move", "_apply_copy", "_apply_delete",
    "replay_journal", "_apply_journal_entry",
    "start_project_watcher", "stop_project_watchers",
    "register_server", "mark_online", "mark_offline", "get_status_snapshot",
    "register_project", "read_projects", "get_project_dir", "ensure_dirs",
    "start_infrastructure_stream", "stop_all_streams",
    "close_listeners", "flush_dirty_checkpoints",
    "subscribe_project_streams", "run_reconciliation", "run_janitor",
    "reopen_pools", "close_top_level_pools", "drain_top_level", "hard_stage", "close_all_pools",
    "load_engine_settings", "save_engine_settings", "resolve_drain",
    "load_pending", "save_pending", "pending_count", "resume_pending",
    "begin_run", "end_run", "run_catch_up", "run_recovery_reconciliation", "resolve_catch_up",
]
