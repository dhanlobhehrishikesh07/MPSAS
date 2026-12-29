# Pack: simulation lab

Build fakes for external services that can be told to be slow, to fail, to return rate-limit errors (429) and to drop.
- Run several simulated devices against one shared fake.
- Use a controllable clock and a fixed random seed, so a run repeats.
- Scenarios: cold start, steady, bandwidth drop and return, error burst, slow disk, device crash, many devices.
- Workloads: small files, mixed, large files. Check file checksums after every run.
- Compare against fixed settings, several runs each.
Results are `simulated` evidence. Record what the fakes do not model.
