# A5 part 30: archived text and Mermaid sources (2027-01-02)

Read: .gitattributes, README.md, the latency CSV, six guides and plans, and 19 .mmd files, all under
docs/archive/local-copy-2026-12-28. Purpose: a frozen copy of 71 local files, with the guides, plans and
diagrams that describe the code as it was.

Method for the diagrams: VB-A1, VB-A2, VB-A4 read whole; the combined FIXED_v2 file read for every line not
already in those three; CORRECTED read as its difference from FIXED_v2 (2 lines); FIXED_v2 (1) is byte-identical.
The 13 master snapshots were read oldest first, skipping lines identical to one already read (104,291
characters of new lines). Five files under docs/diagrams/ are byte-identical to files read here.

Text files: five guides and plans equal their docs/history copies except a two-line status header (diff). The
hardware test guide differs from docs/current only where the archive copy is older (manual monitor start,
hand-set large baseline). Audit checklist and batching plan counts add up (29 batches, 785 functions).

Diagram warnings checked against the register: half-uploaded file published as complete (F-014), hard exit
skips the log flush (F-156), flush retried without limit (F-164), no cycle guard (F-160). detach() read in code
(F-174). The transfer-shard warning about hash() across restarts: the queues are in memory only (reading).

NOT CHECKED: the other diagram warnings one by one; function names, line numbers and edges against the code of
any version; rendering in Mermaid or draw.io; the CSV figures against their source.
