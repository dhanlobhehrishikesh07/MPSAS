# A5 part 17 reading notes (level: reading)
F-116: six diagram files hold one Windows user path inside a quoted example sentence ("I am Device X").
The account name is not copied here. Whether it is a real account name is not known.
F-117: docs/current/real-hardware-test-guide.md Test 7 expects reclaim within 10 s of the last heartbeat.
throttle_monitor.py calls reclaim_stale_leases only when tick_num % 6 == 0 (about every 30 s) and
fleet_client.py treats an entry as stale after 2 x 5 = 10 s. By calculation one surviving device reclaims
between 10 s and about 40 s after the last heartbeat.
F-118: the same guide, section 3, says to update CAUTION_REFERENCE.md; no such file in the repository.
Section 0 says gui.py line 149 still says v25.3; the title in gui.py line 150 says v25.4E.
F-119: the same guide, section 0, says the large-file baseline is not set by hand; Test 2 says to hand-set it.
F-120: docs/current/multigate-adaptive-throttling-developer-reference.md describes Gate 3 (api_quota) and the
fleet cooldown as fed by 429/503, but no api_quota gate is built (F-019) and write_global_cooldown has no
caller (F-007). Its tick steps and wiring summary resize two pools; _run_tick resizes five.
The file is already marked "Partly old".
Checked and found consistent: core.py exposes the names the test guide tells a tester to read.
Lease heartbeats are refreshed by try_lease whenever tokens are granted (no new code finding).
tools/check_docs.py passed (81 documents); it was not reviewed for what it checks.
