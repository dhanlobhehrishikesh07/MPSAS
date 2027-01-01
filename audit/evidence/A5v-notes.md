# A5 part 22 notes: Section 5 root-cause guide, read in full
## Guide rules against code
- 5A.2 floor must be at most ceiling x 0.5 for every gate: holds for derive_floor (bandwidth, disk), not for the
  admission floor (simulated, A5v-results.txt): F-130.
- 5D.3 enforcement must act on the large pool: not built, the code only logs (reading): F-131.
- 5E.3 and 5E.4 self-calibrated refill rate (seed 3) and measured worker footprint: not built, 5 and 50 MB remain
  (reading): F-132. The guide's Google quota figures were not checked.
- 5C.3 text says use the more conservative baseline; its formula uses max and applies the margin twice: F-133.
  The code uses the lower value (reading, _current_baseline_mbps_large).
## Differences not raised (history guide; later choices in code)
0.85 floor margin not used; CV threshold 0.15 (guide 0.25); at most 7 trials (guide 6); rate_to_lanes replaced by
bdp_lanes.
## Already recorded (not repeated)
Half-uploaded file published F-014; failed upload dropped with no requeue F-021 (A4_transfer.py rerun today, same
result); admission samples F-011; refill per device F-005; pools against the grant F-015; large baseline F-018.
