# Pack: run log contract

So that real runs can later confirm or disprove findings, each run records (one JSON object per line):
- run: id, commit, device (made-up label), settings, workload (file count and sizes)
- each decision: time, inputs with units, old limit, new limit, reason
- each transfer: size, start, end, result, retries
- totals: files per hour, bytes per second, errors, recovery time, checksum failures
No file names that identify people, no paths with user names, no keys or tokens.
