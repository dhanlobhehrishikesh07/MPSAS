> **Document status: Partly old.** See the [register](../../../governance/DOCUMENT_REGISTER.md).

# Visual Master by part

Arrows between different boxes are only in the [full picture](../visual-master.svg).

| Part | Contents |
|---|---|
| [global-state](global-state.md) | GLOBAL STATE — apply_ops.py / calibration.py / config.py / drive_client.py / firebase_client.py / fleet_client.py module level |
| [A1](a1.md) | A1 · apply_ops.py — pool sizing & folder/move/copy/delete<br>A1 · apply_ops.py — create/download pipeline<br>A1 · calibration.py — baseline sampling<br>A1 · calibration.py derivation/ceilings/orchestration + config.py |
| [A2](a2.md) | A2 · drive_client.py<br>A2 · firebase_client.py — core primitives<br>A2 · firebase_client.py — device identity/validation<br>A2 · fleet_client.py — clock sync & quota bootstrap<br>A2 · fleet_client.py — token leasing<br>A2 · fleet_client.py — cooldown, heartbeat & stale-lease reclaim |
| [A3](a3.md) | A3 · gate.py — module-level helpers<br>A3 · gate.py — Gate class<br>A3 · indexed_store.py — IndexedDict class<br>A3 · infra_stream.py — Firebase listener & event merge<br>A3 · infra_stream.py — server/project registration & status |
| [A4](a4.md) | A4 · inventory.py — path helpers & per-project locking<br>A4 · inventory.py — RAM-first load & async flush-to-disk pipeline<br>A4 · inventory.py — CRUD, path resolution & recursive delete support<br>A4 · janitor.py — periodic per-project maintenance |
| [A5](a5.md) | A5 · journal.py — write/read journal & checkpoints<br>A5 · readiness.py — pre-dispatch readiness gate<br>A5 · reconciliation.py — self-healing consistency pass<br>A5 · replay.py — journal replay on startup/reconnect |
| [A6](a6.md) | A6 · state.py — pool sizing (TRANSFER / LARGE_PAYLOAD / SYNC_DISPATCH)<br>A6 · state.py — gate init, chunk/completion reporting & velocity<br>A6 · state.py — project state & receiver/sender path marks<br>A6 · state.py — GUI update bridge<br>A6 · state.py — ready events (file & folder)<br>A6 · state.py — per-uuid journal gsid tracking & safe prune floor |
| [A7](a7.md) | A7 · stream_bridge.py — Transfer-side event pipeline<br>A7 · stream_bridge.py — Journal-side event pipeline<br>A7 · sync_ops.py — chunked upload pipeline<br>A7 · sync_ops.py — folder/copy/move/delete senders<br>A7 · thread_registry.py — ThreadRegistry class |
| [A8](a8.md) | A8 · throttle_monitor.py — breach detectors & Gate 4 limit<br>A8 · throttle_monitor.py — pool-target derivation<br>A8 · throttle_monitor.py — monitor daemon lifecycle & tick orchestration<br>A8 · transfer.py — Transfer-index writes<br>A8 · utils.py — shared primitives<br>A8 · watcher.py — _ProjectWatcher class + lifecycle functions |
| [A9](a9.md) | A9 · worker_pool.py — ElasticWorkerPool class |
| [B1](b1.md) | B1 · icl_handlers/ — remote engine control (Layer 3)<br>B1 · scl_handlers/ — PID lock & ICL bridge helpers<br>B1 · scl_handlers/ — launch handlers<br>B1 · scl_handlers/ — shutdown & restart cascades |
| [C1](c1.md) | C1 · command_center.py — Firebase command writer & telemetry readers<br>C1 · cc_bridge.py — local loopback state bridge (Layer 1 ↔ GUI)<br>C1 · core.py — backward-compatible facade<br>C1 · debug_logger.py — dispatcher pipeline & handler class<br>C1 · debug_logger.py — log-level API<br>C1 · icl_loader.py — Firebase gui_control listener & dispatcher |
