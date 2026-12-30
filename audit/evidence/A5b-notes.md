# A5 part 2 reading notes (level: reading)
F-036: janitor.py deletes the Drive chunks and the transfer entry once every registered receiver is COMPLETED.
reconciliation.py later re-applies a missing file through _apply_create_file, which needs that entry to
download; apply_ops._download_file_chunks gives up without it. The file cannot be fetched again.
F-037: replay.py catches a failed entry and continues; the next success moves the checkpoint past it.
F-038: journal._next_gsid uses this computer's clock; replay only considers entries above the checkpoint.
F-039: janitor marks an IN_PROGRESS transfer FAILED 15 minutes after it started, not after it last moved.
F-040: setup.py installs unpinned package versions at start when one is missing.
