# A5 part 31: text under docs/diagrams (2027-01-02)

Read: the 12 part files and README under docs/diagrams/visual-master/parts/, in full. The four .md wrappers under
docs/diagrams/function-batches/: each holds one block identical to its .mmd source (by script), which was read in
part 30 through its byte-identical archive copy; the lines outside the block (status, heading) were read here.

Finding F-175: the part pages carry the boxes of the 52 groups but no arrows at all, including 166 arrows between
boxes of the same group. Eleven boxes that sit outside every group are on no part page: nine references to other
modules or callers (EXT_*), and two real functions, _route and subscribe_project_streams (SB1, SB9). The README
says only that arrows between different boxes are in the full picture. GAP_LIST GAP-06 is closed by these pages.
The box text that is present equals the full source.

One warning checked against code: janitor "consensus check misses late-joining servers". run_janitor's per-entry
step takes the receivers from the currently registered list (janitor.py 116-125), so a server registered before
cleanup is waited for. No finding.

The register was searched by keyword for a few other serious warnings (half-uploaded file, checksum of an
unreadable file): already recorded as F-014 and F-066.

NOT CHECKED: the other warnings in the part pages one by one; file names, line numbers, signatures and "dead code"
claims against the code; rendering on GitHub; the SVG, PNG and drawio files in the same folders.
