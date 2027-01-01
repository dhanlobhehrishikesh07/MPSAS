# A5 part 36: Issue 1 and Issue 4, structural, concurrency and Phase 1 Word documents (level: reading)
## Method
All text, tables and metadata (A5zh_docx.py); no tracked or hidden text, comments or drawings.
## Finding
- F-187: Phase1-3 checklist rows B1-B5 and its open issue 2, compared with the test tables in
  docs/history/guides/dynamic-multigate-developer-guide.md and section4-split-developer-guide.md.
## Observations (no new finding)
- The name-index bypasses in the Issue 4 guides are handled in current code: inventory.py builds IndexedDict
  shelves, and the move functions in sync_ops.py and apply_ops.py assign a copied record.
- Concurrency guide relies on stability checks on non-Windows systems: its weakness is F-153.
- Phase 1 guides keep the 50% abort threshold for chunk uploads: its effect is F-014.
- The checklist's order-dependent test is F-001. Its two missing tests (resize under load, download baseline)
  were not searched for again in this part.
## NOT CHECKED
The documents' timings, benchmarks and test results; no project tests run.
