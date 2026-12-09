
#### cpu-fsync, bursty

| store | settings | runs | appends/s | p50 | p99 | p99.9 | max | 200 KiB p99 / max | barrier p50 / p99 / max | non-barrier p99 / max | burst of 12 p50 / p99 / max | syncs/s | sync p99 / max | worst append during a sync | worst append outside syncs | exposure p99 / max |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| durable-log-nosync | - | 3 | 829 [814-832] | 0.012 [0.012-0.013] | 5.46 [4.73-17.8] | 95.1 [68.1-127] | 152 [120-203] | 17.0 [2.17-24.0] / 45.6 [22.8-122] | - | - | 0.699 [0.693-0.761] / 99.5 [73.2-137] / 152 [121-203] | 0 [0-0] | - / - | - | 152 [120-203] | - |
| durable-log-crate | 32 MiB, background | 3 | 344 [240-393] | 0.009 [0.009-0.011] | 337 [247-515] | 588 [488-1158] | 716 [700-1510] | 29.4 [5.03-1398] / 88.4 [36.4-1398] | 337 [247-478] / 675 [637-1433] / 716 [700-1510] | 2.93 [1.88-20.2] / 175 [168-1398] | 0.802 [0.778-0.872] / 828 [727-1553] / 1256 [1109-2428] | 5 [4-7] | - / - | - | - | - |

Values are the median of the runs, with [min-max] across runs. Latencies in ms.

### Latency by append kind

The p99 ratio is to the p99 of `durable-log-nosync` in the same cell, mode and rep (median of the reps). "Plain reading" is the target on the plain row; "barrier-inclusive reading" is the target on the all row.

#### cpu-fsync, bursty

| store | settings | appends | runs | p50 | p99 | p99.9 | max | p99 / control | p99 vs 100 ms |
|---|---|---|---|---|---|---|---|---|---|
| durable-log-crate | 32 MiB, background | plain | 3 | 0.009 [0.008-0.010] | 2.93 [1.88-20.2] | 122 [105-276] | 175 [168-1398] | 0.40 | under |
| durable-log-crate | 32 MiB, background | barrier | 3 | 337 [247-478] | 675 [637-1433] | 716 [700-1510] | 716 [700-1510] | 116.59 | over |
| durable-log-crate | 32 MiB, background | all | 3 | 0.009 [0.009-0.011] | 337 [247-515] | 588 [488-1158] | 716 [700-1510] | 45.29 | over |

Latencies in ms: median of the runs, with [min-max]. "p99 vs 100 ms" compares the median p99 with 100 ms.

### Sync timing and spare waits (durable-log-crate, from `Journal::info()`)

Over the measured window. Pass time runs from the capture to the end of the pass's last `fdatasync`. Exposure is per certifying pass: how long its oldest record was visible but not durable. The maxima, and the spare waits since open, include the warm-up.

| cell | mode | settings | runs | MiB/s | passes/s | pass mean / max | exposure mean / max | spare waits | spare wait | spare waits since open | spare wait since open |
|---|---|---|---|---|---|---|---|---|---|---|---|
| cpu-fsync | bursty | 32 MiB, background | 3 | 1 [0-1] | 5.40 [3.67-7.33] | 183 [134-271] / 501 [415-1177] | 389 [282-560] / 782 [728-1808] | 0 [0-1] | 0.000 [0.000-1397] | 1 [0-1] | 28.2 [0.000-1397] |

Times in ms: median of the runs, with [min-max].
