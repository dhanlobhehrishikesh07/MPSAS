# 🚀 The MPSAS Journey

From a first sync app to a self-adjusting one, in **72 versions** (April to October 2026).

## 🗺️ The road

```mermaid
timeline
    title MPSAS in 2026
    April : 🌱 v01-v02 First sync app
    May : 🎮 v03-v08 Remote start and stop
    May to July : 🐞 v09-v13 Fewer sync mistakes
    Early July : 🧩 v14-v23 Split into modules
    Mid July : 🖥️ v24-v31 Command Centre
             : 🎨 v32-v35 New window trial and logging
             : 🚦 v36-v51 Adaptive throttling
             : 🛡️ v52-v54 Safer files
             : 📊 v55-v58 Gate visualizer
    August : ⚙️ v59-v66 Elastic workers
    October : 🛑 v67-v72 Safe stop and recovery
```

## 📈 How the code grew

```mermaid
xychart-beta
    title "Main Python code (lines)"
    x-axis [v02, v08, v13, v23, v31, v35, v51, v54, v66, v72]
    y-axis "Lines" 0 --> 18000
    bar [2906, 3565, 4422, 6014, 7772, 8380, 12564, 13278, 14400, 17578]
```

Tests grew from **0** to **14,428** lines 🧪

## 📖 Stage by stage

| | Versions | When | What changed | Why it matters |
|---|---|---|---|---|
| 🌱 | v01–v02 | 4–7 Apr | First window, Firebase, file lists, journals | Syncing works |
| 🎮 | v03–v08 | 5–9 May | Remote start and shutdown, transfer limits | Control from another PC |
| 🐞 | v09–v13 | 15 May – 6 Jul | Fixed double uploads and stale data, added retries | Fewer mistakes |
| 🧩 | v14–v23 | 7–10 Jul | `sync_engine` folder, detailed logs, checkpoints | Easier to fix and recover |
| 🖥️ | v24–v31 | 12 Jul | Command Centre tab | Manage other devices |
| 🎨 | v32–v35 | 12–14 Jul | Tried a Qt window, went back, improved logging | Better window and logs |
| 🚦 | v36–v51 | 15–17 Jul | Calibration, gates, shared quota | Speed adjusts itself |
| 🛡️ | v52–v54 | 19 Jul | Safer saving, file readiness checks | Less risk of damaged files |
| 📊 | v55–v58 | 20 Jul | Gate visualizer tool | Throttling can be seen |
| ⚙️ | v59–v66 | 23–25 Aug | Worker pools that grow and shrink | Scales with conditions |
| 🛑 | v67–v72 | 15–22 Oct | Clean stop, force stop, crash recovery, catch-up | Safer restarts |

## ⭐ Turning points

- 🧩 **v14** the code was split into modules
- 🚦 **v36** adaptive throttling began
- 🛑 **v69** about 7,000 lines added, mostly for stopping and recovery

## 🔍 Explore

See [CHANGELOG.md](CHANGELOG.md), or compare any two versions: [v35 to v36](https://github.com/dhanlobhehrishikesh07/MPSAS/compare/v35...v36).

> Dates are the last code edit times of saved folders. `v07` and `v19` may be incomplete copies. The line chart leaves out tests and `gate_visualizer`. “Why it matters” describes what each change was meant to do.

<!-- UPDATING: for each new stage, add one line to the timeline, one table row, and one version and line count to the chart. -->

See also: [DOCS_BY_VERSION.md](docs/DOCS_BY_VERSION.md)
