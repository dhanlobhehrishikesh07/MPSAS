# A5 part 19 notes: four old audit reports, read in full (level: reading)
## Old defect claims against today's code
- Janitor removes a transfer in flight: janitor.py now deletes only UPLOAD_COMPLETE entries that every registered
  receiver has finished. Not reproduced by running.
- Zero-filled files left after a hash mismatch: downloads now go to a staging file, and a mismatch is quarantined
  and retried (related: F-092). Not reproduced by running.
- Folders flattened into the project root: parent folders are now created before writing. The path that falls back
  to the root was NOT traced here (related: F-041).
- Aborted large uploads are not queued again: still open, F-021.
- Chunk upload failures: related F-069. The 185 s write timeout was NOT checked.
- Real-hardware acceptance never passed (full audit F-1): no real-run evidence seen in this audit (D-004).
- Fleet pool scope described two ways (full audit F-2): still open, now F-122.
- VERSION order (full audit F-3): no VERSION file exists now.
- Caution numbers cited in code that the guide does not have (full audit F-4): still in the comments, in F-122.
  The guide itself is not yet read in this round.
## The reports as evidence
Their run figures come from logs and datasets that are not in the repository, so they were NOT verified.
Treat them as claims. F-124 lists internal contradictions.
