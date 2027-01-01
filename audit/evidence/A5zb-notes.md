# A5 part 27 notes: history guides and plans (13 files), read in full

## F-153 (S1): a file still being written is published half, as complete
- readiness.gate_before_dispatch never blocks: for a file under 4 chunks it only probes open() and ignores the
  result; for a larger one, 0.3 s without a size or time change counts as stable, and it dispatches on timeout too.
- A5zb-results.txt: a 2 s pause by the writer published half the file with the checksum of that half,
  UPLOAD_COMPLETE, once. The rest was never sent (F-033). If the upload lasts longer than the pause, the checksum is
  of the full file and the chunks of half, so receivers cannot verify it (F-026).
- A5zb-sender.txt: the sender's reconciliation then replaced its own complete file with the half copy; the second
  half was nowhere under the project folder. Needs the transfer entry and chunks still present, and the pass
  running after the writer finished.
- Not run: Windows. The guide calls the Windows open() probe a proof; Python's open() normally does not refuse a file
  that another writer holds with sharing (knowledge, not tested). Which copy tools share is NOT CHECKED.

## Guides against code
- concurrency-fix: staging file and atomic rename, per-chunk read retry and shared retry constants are present.
  Sender gate: F-153, F-154. Its throughput figures are estimates it says to measure; no measurement checked.
- issue1, issue4-fix, issue4-bypasspoints: superseded by IndexedDict. One ID per name: F-155.
- logging-pipeline: dispatcher, batch flush, 300 lines per tick, one insert per tick and flush on window close are
  present. Hard exit loses the tail: F-156.
- phase1, 1J addendum, 1J subsections: five pools exist and are resized each tick; sync_ops has no raw thread.
  Twelve related test files pass, 84/84 (A5zb-tests.txt). state.py comments are out of date: F-157.
- structural-surgery: self-indexing records and replace-not-mutate are present. Its 129/129 result is not re-run.

## Plans against code
- analysis-batching, visual-batching: process plans; the files they name are in docs/archive. No product rule to test.
- multigate-blueprint, status-and-roadmap: open items already recorded (F-012, F-019, F-126, F-128, F-131, F-132,
  F-139, F-141). The roadmap's "gating math is live and correct" is contradicted by earlier findings; History.
