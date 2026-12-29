# MPSAS (One Click Server)

A Python desktop app that keeps project folders in sync across several computers. **Firebase** carries the status and the change records. **Google Drive** carries the file data.

## Features

- File and folder sync in chunks, with checksum checks
- Live status of each server
- Speed limits that adjust to the device and network
- Remote start and stop from the Command Centre
- Safe stop, with unfinished work continued at the next start
- A separate [gate visualizer](gate_visualizer/) that replays speed control from a log

## Run it

1. Install Python 3.10 or newer.
2. Put `serviceAccountKey.json` (Firebase) and `client_secrets.json` (Google Drive) next to `main.py`. Never commit these files.
3. Run `python main.py`, or double-click `run.bat` on Windows. Missing packages are installed at start.

To use your own cloud project, change the database address in `sync_engine/config.py` and `initiator.py`, and the Drive folder ID in `sync_engine/config.py`.

To try two servers on one PC, place two copies in two different folders and run both.

## Project layout

| Path | Contents |
|---|---|
| `main.py`, `gui.py`, `threads.py` | Start-up, window and engine control |
| `sync_engine/` | Sync logic |
| `initiator.py`, `scl_handlers/`, `icl_handlers/` | Remote control |
| `gate_visualizer/` | Log replay tool |
| `tests/` | Automated tests |
| `docs/versions/` | One note for each version |
| [`docs/`](docs/README.md) | Current documents, diagrams and history |

## History

- [Notes for all 72 versions](docs/versions/README.md): what changed, why, and what was checked
- [Documents by version](docs/DOCS_BY_VERSION.md): which document belongs to which version
- [Diagrams](docs/README.md)
- [Journey](JOURNEY.md): how the project grew
- [Changelog](CHANGELOG.md)
- [Module design](MODULARIZATION.md) (partly old)

Each version has a tag, `v01` to `v72`. For example: `git checkout v52`

## Tests

```
pip install pytest
python -m pytest tests
```

Latest run (28 December 2026, commit `41e1cbc`, Linux): 470 passed, 4 failed, 13 skipped. The failures are in `test_apply_ops_section6c.py` (1) and `test_pool_split_section5c_i.py` (3). Results can differ on other computers. The tests use fake Firebase and Drive services.

## License

GNU GPL v3. See [LICENSE](LICENSE).

## Audit

A public, session-by-session audit is in progress. Status, findings and evidence: [audit/](audit/START_HERE.md).
