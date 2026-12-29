# Pack: adaptive control (throttling, scaling, rate limiting)

| Quality | Question | Typical test |
|---|---|---|
| Sense | do readings match reality, in the right units? | inject known conditions |
| Adapt | does it use spare capacity? | compare with the best fixed setting |
| Protect | does it back off and respect shared limits? | errors, overload, many devices |
| Heal | does it recover without help, losing nothing? | cut and restore, crash and restart |
| Remember | does it reuse what it learned? | second run against first |
| Explain | can each decision be understood from the log? | replay one run |

For every control loop record: input, unit, sampling, staleness, decision rule, limits, actuator, and who else writes it.
Check: unit mixing, old samples reused, oscillation, starvation, limits that never bind, calculated values that control nothing.
