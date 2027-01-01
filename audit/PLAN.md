# Plan

## Focus (deepest work)
The MultiGate adaptive throttling engine, wherever its logic lives. The whole project is audited; no file is excluded in advance.
Aim: raise files per hour and recover by itself, without losing or corrupting files.
Template: v0.2.1.

## Stages
| Step | Work | Done when |
|---|---|---|
| A0 | baseline: commit, environment, tests, secret scan | results saved |
| A1 | inventory; trace everything that reaches the focus; set depth | no file at `TBD` |
| A2 | expected behaviour and acceptance criteria | owner approved them |
| A3 | as built: data flow, threads, shared state, units | every requirement linked to code or marked missing |
| A4 | focus verification (D3) | each focus requirement has a verdict |
| A5 | rest of the project (D1, D2) | coverage complete |
| A6 | system tests: multi-device, long run, recovery, benchmarks | results with evidence level |
| E | expectation audit: owner's wishes against what was shown | each wish has a verdict |
| A7 | gaps and roadmap, in dependency order | owner approved |
| A8 | independent review in a fresh chat | challenges answered |

Find everything first, then fix in separate sessions. The owner may pull forward a fix for data loss,
security, or a bug that blocks testing.

## Depth
- D1: read, purpose, tools, security scan. Every file.
- D2: D1 plus line review, tests, failure cases.
- D3: D2 plus maths, units, concurrency, fault injection, experiments.
Raise depth when tracing shows a file affects the focus. Never lower it.

## Severity
S1 data loss, crash or security hole. S2 wrong result or feature not connected.
S3 fails in an edge case. S4 cleanup or wording.

## Success goals
Record the owner's wishes as requirements of kind `expectation`, each with a way to test it.
Correct and complete results come before speed. Set numbers in A2, per workload.

## Borrowed from (guidance only, no compliance claim)
ISO/IEC/IEEE 12207 (life cycle), ISO/IEC 25010 (quality), ISO/IEC/IEEE 29148 (requirements), IEEE 1028 (reviews).

## Session estimate (D-008, approved 2027-01-01)
Estimates, not limits. Depth rules and D-007 win over the count; anything not fully checked stays `PARTIAL`.

| Stage | Sessions | Content, in order |
|---|---|---|
| A5 rest | 6 | remaining Python; history guides and plans; reference, testing notes and versions; archived text; diagrams; XML, Word, Excel, PDF and images |
| A6 | 6 | setup and speed against best fixed lanes; drops, errors and recovery; probing and limit logs; 1-3 device sharing; must-never rules; real devices, Drive and Firebase |
| E | 1 | verdict for each wish |
| A7 | 1 | gaps and roadmap |
| A8 | 2 | independent review |

Fix sessions and re-checks are not counted.
