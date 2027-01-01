# A5 part 34: five Word reports and guides, Sync Audit PDF (level: reading)
## Method
Word: all text, tables, header, footer, footnotes, comments and metadata (A5zh_docx.py); no embedded media.
The one thumbnail (5-version report) was viewed: blank. PDF: 16 pages of extracted text and metadata; no images or annotations.
## Observations (no new finding)
- Dynamic MultiGate guide: its try_lease sample returns the requested amount as granted. The current code does not
  copy this: sync_engine/fleet_client.py try_lease takes min(requested, pool).
- Sync Audit PDF and Sender_Receiver report: a file whose chunk upload failed was not queued again. Same as F-021;
  related F-069. These are the documents' claims about older builds.
- Sender_Receiver report: 19 of 74 large files completed and files/hour stayed at 0 in the large phase. Historic;
  input for A6 (large-file load) and the expectation audit. Its count contradictions are already F-124.
- v25.4E report: Gate 4 stayed at 7, limited by a bandwidth gate whose floor equalled its ceiling, over a 108 s run.
  Historic; A6 should record floor, ceiling and the gate that binds on the current build.
- Both guides set 9,000-11,000 files/hour as a floor for the small-file burst.
## NOT CHECKED
The reports' numbers against their source logs and data (not in the repository); the Word copies against the
Markdown/PDF copies in docs/history; tests or experiments (none run in this part).
