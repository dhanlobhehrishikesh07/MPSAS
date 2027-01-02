# A5 part 37: last Word guides, Excel files, images, LICENSE (level: reading)
## Read and how
- Section 5, 6, 7 and 7F Word guides: all text, tables, header, footer and metadata (A5zh_docx.py). No tracked or
  hidden text, comments or drawings. Word-for-word the same as the Markdown guides read in parts 22-25, apart from
  the "Document status" line in the Markdown and two underscore artifacts (A5zl-compare.txt). Punctuation and
  symbols were not compared by script. F-130 to F-143 therefore apply to the text of these copies too.
- MPSAS_Diagrams_Report.xlsx and MPSAS_Organization_Report.xlsx: every cell, formula and stored value
  (A5zl_xlsx.py), chart titles and ranges. They record a file rename and clean-up; no throttling content.
- Function list 2026-09-30: byte-identical to docs/history/reference/functions-list.xlsx, read in part 29.
- Function list 2026-09-26: differs only in columns G-J of 459 "Not started" rows (empty) and the batch counts
  (A5zl-functions.txt). Closed by comparison; F-170 applies.
- LICENSE: read in full. Part 28 recorded it as byte-identical to the system GPL-3 text.
## Images (stay PARTIAL)
visual-master.png and the archived VISUAL_MASTER png are one file (same SHA-256), 1398x1428. The diagram fills a
thin band and box text is a few pixels high: viewed whole and enlarged, it cannot be read. Whether it matches the
.drawio or .mmd sources was not established.
## Observations (no new finding)
- SHA-256 in the clean-up reports match repository files: 17 of 17 and 42 of 43 (A5zl-hashes.txt). The one not
  found is Project_Summaries_IntercomOS_and_MPSAS.pdf; git log shows no commit of that name.
## NOT CHECKED
Report claims about the original zips (not available); workbook formulas were not recalculated; timings and test
results in the guides; no project tests run.
