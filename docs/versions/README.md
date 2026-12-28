# MPSAS Version Notes

All 72 versions, oldest first. Select a version to read its note.

[Documents by version](../DOCS_BY_VERSION.md) links each document to these notes.

Dates come from file edit times. A later version may be a side copy that lacks an earlier fix; its note says so where this was found.

**Risk:** 🟢 small and local · 🟡 changes behaviour · 🔴 can affect data, startup or shutdown

## Stages

- [v01 to v09](#v01-to-v09): Early app
- [v10 to v23](#v10-to-v23): Modules and early fixes
- [v24 to v35](#v24-to-v35): Command Centre and GUI
- [v36 to v45](#v36-to-v45): Speed control, part 1
- [v46 to v54](#v46-to-v54): Speed control, part 2, and race fixes
- [v55 to v58](#v55-to-v58): Gate visualizer
- [v59 to v66](#v59-to-v66): Worker pools
- [v67 to v72](#v67-to-v72): Safe stop and final tests

## v01 to v09

**Early app**

| Version | What changed | Date | Risk |
|---|---|---|---|
| [v01](v01.md) | First saved version | 04 Apr 2026 | 🔴 |
| [v02](v02.md) | Real file sync begins | 07 Apr 2026 | 🔴 |
| [v03](v03.md) | Remote control and adaptive speed | 05 May 2026 | 🔴 |
| [v04](v04.md) | Send all records together | 06 May 2026 | 🔴 |
| [v05](v05.md) | Watch folders by events, upload in parallel | 06 May 2026 | 🔴 |
| [v06](v06.md) | Faster and tougher under load | 09 May 2026 | 🔴 |
| [v07](v07.md) | Remote control files missing | 09 May 2026 | 🟡 |
| [v08](v08.md) | Some files return | 09 May 2026 | 🟢 |
| [v09](v09.md) | Stop the upload loop | 15 May 2026 | 🔴 |

## v10 to v23

**Modules and early fixes**

| Version | What changed | Date | Risk |
|---|---|---|---|
| [v10](v10.md) | Stop double uploads, catch missing files | 04 Jul 2026 | 🔴 |
| [v11](v11.md) | Skip re-checking unchanged files | 04 Jul 2026 | 🟢 |
| [v12](v12.md) | Old data no longer overwrites new data | 05 Jul 2026 | 🔴 |
| [v13](v13.md) | Identify by path and ID, not only name | 06 Jul 2026 | 🔴 |
| [v14](v14.md) | Split one file into modules | 07 Jul 2026 | 🔴 |
| [v15](v15.md) | Deep logging and first transfer race fix | 08 Jul 2026 | 🔴 |
| [v16](v16.md) | Saved copy without the transfer fix | 08 Jul 2026 | 🔴 |
| [v17](v17.md) | More engine logging | 08 Jul 2026 | 🟢 |
| [v18](v18.md) | App logging and GUI fixes return | 08 Jul 2026 | 🟡 |
| [v19](v19.md) | Engine folder missing | 08 Jul 2026 | 🔴 |
| [v20](v20.md) | Two race fixes together | 09 Jul 2026 | 🔴 |
| [v21](v21.md) | Saved copy without the journal fix | 09 Jul 2026 | 🔴 |
| [v22](v22.md) | Journal fix returns; empty files fixed | 09 Jul 2026 | 🔴 |
| [v23](v23.md) | Remote control uses the right database | 10 Jul 2026 | 🟡 |

## v24 to v35

**Command Centre and GUI**

| Version | What changed | Date | Risk |
|---|---|---|---|
| [v24](v24.md) | Command Centre | 12 Jul 2026 | 🟡 |
| [v25](v25.md) | Three layers on screen and less lag | 12 Jul 2026 | 🟡 |
| [v26](v26.md) | Start and stop each layer | 12 Jul 2026 | 🔴 |
| [v27](v27.md) | All buttons are visible | 12 Jul 2026 | 🟢 |
| [v28](v28.md) | Command log and remote start fix | 12 Jul 2026 | 🟡 |
| [v29](v29.md) | New look | 12 Jul 2026 | 🟢 |
| [v30](v30.md) | Name and look on all tabs | 12 Jul 2026 | 🟢 |
| [v31](v31.md) | Remote control connects reliably | 12 Jul 2026 | 🟡 |
| [v32](v32.md) | Qt interface | 12 Jul 2026 | 🟡 |
| [v33](v33.md) | Back to Tkinter, lighter Command Centre | 14 Jul 2026 | 🔴 |
| [v34](v34.md) | Local and remote start do the same steps | 14 Jul 2026 | 🟡 |
| [v35](v35.md) | Logging no longer freezes the window | 14 Jul 2026 | 🟡 |

## v36 to v45

**Speed control, part 1**

| Version | What changed | Date | Risk |
|---|---|---|---|
| [v36](v36.md) | Smart speed limits: the rules and the math | 15 Jul 2026 | 🟢 |
| [v37](v37.md) | Sharing one limit across devices | 15 Jul 2026 | 🟢 |
| [v38](v38.md) | Monitor that controls the limits | 15 Jul 2026 | 🟢 |
| [v39](v39.md) | Monitor tests | 15 Jul 2026 | 🟢 |
| [v40](v40.md) | Monitor switched on | 15 Jul 2026 | 🔴 |
| [v41](v41.md) | Fix server time | 15 Jul 2026 | 🟡 |
| [v42](v42.md) | One shared pool for all devices | 15 Jul 2026 | 🟡 |
| [v43](v43.md) | Server time fixed again | 15 Jul 2026 | 🟡 |
| [v44](v44.md) | Saved copy without the pool fix | 16 Jul 2026 | 🟡 |
| [v45](v45.md) | Pool fix returns, test bench removed | 16 Jul 2026 | 🟡 |

## v46 to v54

**Speed control, part 2, and race fixes**

| Version | What changed | Date | Risk |
|---|---|---|---|
| [v46](v46.md) | Limits can move again; correct units | 16 Jul 2026 | 🔴 |
| [v47](v47.md) | Separate lane for large files | 16 Jul 2026 | 🔴 |
| [v48](v48.md) | Slow networks no longer stuck at one worker | 17 Jul 2026 | 🔴 |
| [v49](v49.md) | Better measurements and limited retries | 17 Jul 2026 | 🔴 |
| [v50](v50.md) | Small-file workers use the gate limits | 17 Jul 2026 | 🔴 |
| [v51](v51.md) | Faster duplicate check | 17 Jul 2026 | 🟡 |
| [v52](v52.md) | No more duplicate folders | 19 Jul 2026 | 🔴 |
| [v53](v53.md) | Locks for shared data | 19 Jul 2026 | 🔴 |
| [v54](v54.md) | Do not read or show unfinished files | 19 Jul 2026 | 🔴 |

## v55 to v58

**Gate visualizer**

| Version | What changed | Date | Risk |
|---|---|---|---|
| [v55](v55.md) | Gate visualizer | 20 Jul 2026 | 🟢 |
| [v56](v56.md) | Everything can be scrolled | 20 Jul 2026 | 🟢 |
| [v57](v57.md) | Valves, AIMD panel and full pipeline | 20 Jul 2026 | 🟢 |
| [v58](v58.md) | Opens maximised, clearer controls | 20 Jul 2026 | 🟢 |

## v59 to v66

**Worker pools**

| Version | What changed | Date | Risk |
|---|---|---|---|
| [v59](v59.md) | Old comments corrected | 23 Aug 2026 | 🟢 |
| [v60](v60.md) | Resizable worker pool | 23 Aug 2026 | 🟡 |
| [v61](v61.md) | Uploads use the shared pool | 23 Aug 2026 | 🔴 |
| [v62](v62.md) | Downloads get a pool for files | 23 Aug 2026 | 🔴 |
| [v63](v63.md) | Download pool resizes live | 24 Aug 2026 | 🟡 |
| [v64](v64.md) | Stress tests for Phase 1 | 24 Aug 2026 | 🟢 |
| [v65](v65.md) | Limit download chunks too | 24 Aug 2026 | 🔴 |
| [v66](v66.md) | Limit file sending too | 25 Aug 2026 | 🔴 |

## v67 to v72

**Safe stop and final tests**

| Version | What changed | Date | Risk |
|---|---|---|---|
| [v67](v67.md) | Lowering a limit now really works | 15 Oct 2026 | 🔴 |
| [v68](v68.md) | Proof with real concurrency | 16 Oct 2026 | 🟢 |
| [v69](v69.md) | Safe stop, restart and catch-up | 20 Oct 2026 | 🔴 |
| [v70](v70.md) | Start and stop fixes | 21 Oct 2026 | 🔴 |
| [v71](v71.md) | Readiness check tests | 22 Oct 2026 | 🟢 |
| [v72](v72.md) | Download staging tests | 22 Oct 2026 | 🟢 |
