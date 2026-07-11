# MPSAS v17 — System Management Wrapper Layer

## Guarantee (verified, not just claimed)
`sync_engine/` is byte-for-byte identical to v3_final (md5 diff = clean).
No file in this update imports sync_engine directly except core.py's
existing facade, which was already true before this update.

## New files
- system_actions.py        single source of truth: ACTIONS routing table + PRIORITY
- command_center.py         the one writer entry point (send_command()) used by gui.py
- icl_loader.py              instance-level (icl) command loader, mirrors initiator.py
- icl_handlers/
    shutdown_server_instance.py   -> thread_manager.stop() only
    restart_server_instance.py    -> toggle to opposite of current state
- scl_handlers/
    start_server_room.py          -> launch process WITHOUT --auto-start
    force_restart_server.py       -> kill (if running) + relaunch --auto-start
    _pid_lock.py                   -> closes the check-then-write PID race

## Modified files (small, targeted)
- gui.py       + imports, + 1-line icl_loader.attach() hook, + "Command Centre" tab
- initiator.py + system_actions validation, + threaded dispatch (no more
                 blocking the listener on a slow handler), removed dead
                 All_Servers node creation

## Untouched
- sync_engine/*  (all 5 layers)
- core.py, threads.py, debug_logger.py, main.py, setup.py, rect.py

## Known follow-ups (flagged, not silently decided)
1. "Instance active" counter needs one new telemetry field
   (instance_active: bool) -- deferred since telemetry redesign is
   explicitly out of scope for this pass. Dot is wired but inert.
2. icl_handlers deliberately do NOT call core.mark_online/mark_offline
   -- they only touch thread_manager, per the isolation rule. This means
   an icl-stopped instance stays "Online" in Online_Servers_Activated
   even though its core engine is paused. Worth a decision later:
   is that correct (process is still alive) or should icl_loader also
   flip a lighter-weight status flag.
3. Firebase Security Rules for /System_Commands access control were
   discussed as the real auth fix -- that's console configuration, not
   code, and isn't included in this file set.
4. If /System_Commands/All_Servers still exists in your live Firebase
   from an earlier version, it's safe to delete manually via console.
