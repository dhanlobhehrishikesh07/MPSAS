# A5 part 28: reference, testing notes, versions (2027-01-01)

Read in full: docs/history/reference/modularization-record.md and latency-by-api-method-median.csv; the four files
in docs/history/testing; docs/versions/README.md and v01.md to v72.md (75 lines of stage tables and 72 notes).

Checked by script (A5zc-versions.txt): all 72 size and date rows match git (v20 against v18, as its note says;
end-of-line spaces ignored); v14 equals v11 except stop_all_streams; v43/v45 and v54/v59 have the same code
structure; v11 core.py has 2480 lines and 116 definitions. All relative links and permalinks in the notes resolve.
Not re-run: every historical test count in the notes.

Open claims in the documents that already have a row: fixed key and pickle (F-009), jitter not called (F-012),
non-atomic inventory save (F-041), full test run aborts (F-103), disk reserve 200 MB (F-128), cooldown not
checked (F-126), download polling for 20 min (F-020, F-022).

The latency CSV holds a cloud project name and two hours of median API times (seconds). No key or token.
No credential file name appears in git history.

functions-list.xlsx: NOT read. Only the Batch Summary sheet and the first rows of Functions were seen; its text is
about 567,000 characters. It stays PARTIAL. version_report.pdf: method page and summary table seen, the per-version
log not read; PARTIAL. LICENSE is byte-identical to the system copy of GPL-3
(/usr/share/common-licenses/GPL-3); not read line by line; left PARTIAL until the owner says whether that counts.
