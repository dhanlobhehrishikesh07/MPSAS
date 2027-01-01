# A5 part 20 notes: certificate and sync audit report, read in full from extracted text (level: reading)
Neither PDF holds raster images. Layout and drawn shapes were not looked at.
## Certificate of audit completion
- It is a completion record of an earlier audit and says itself that it is no warranty of the software.
  Its '100% verified' is a claim, not evidence for this audit.
- The 785 functions it states match the 785 rows in functions-list.xlsx. The rows' content was not read here.
- The other counts (78 files, 22,604 lines, 33 classes) were not checked.
- It names MPSAS_Audit_Report.pdf as a deliverable: F-125.
## Sync audit report (14 July 2026)
- The sums checked in A5t-results.txt agree.
- Its logs and datasets are not in the repository, so the run itself was not verified.
- The one failed file (a chunk upload tried once, never queued again) matches F-021 and F-069. The code now has
  per-chunk retries around reads; F-069 records which upload errors are still not retried.
