# A5 part 29: function workbook and version report (2027-01-02)

Read in full: docs/history/reference/functions-list.xlsx (Batch Summary; Functions rows 2 to 786, every cell of
File, Qualified Name, Line, Logic, Risks and Connections) and docs/history/version_report.pdf (pdftotext, blank
lines and repeated spaces removed; whole text). Purpose: the workbook describes each function and its risks; the
report lists the 72 saved versions and what each changed.

Security scan (A5zd-report.txt): no key, token, email address, user path or database URL in either file's text.
The workbook has no formula, comment, link, hidden row or hidden column. The PDF holds no image.

Claims checked: all 72 date, .py count and test count rows of the report's summary table match the tags, counting
as the report does (gate_visualizer/ apart from v55 on; vtest_race_suite.py counted as a test file).
Selected risk claims of the workbook were compared with the register and, where no row existed, with the code
(A5zd-results.txt). Rows 269 and 365 (a newly joined device does not block cleanup) are wrong: it does. Row 287
(later cycles reach the rest) is wrong: every cycle starts again at the first entry. Row 452 holds leftover
drafting text ("Wait — re-checking").

NOT VERIFIED: the other risk claims one by one; the per-version file and function lists of the report; its copy
and test-log counts (the saved folders are not in the repository). Two claims without a register row were not
tested: row 91 (command-center polls can pile up; related to F-054) and row 242 (two devices creating projects
at once can choose the same id; related to F-159).
