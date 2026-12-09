
#### quiet, bursty

| store | settings | runs | appends/s | p50 | p99 | p99.9 | max | 200 KiB p99 / max | barrier p50 / p99 / max | non-barrier p99 / max | burst of 12 p50 / p99 / max | syncs/s | sync p99 / max | worst append during a sync | worst append outside syncs | exposure p99 / max |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| durable-log-nosync | - | 3 | 926 [925-928] | 0.012 [0.011-0.012] | 0.295 [0.292-0.340] | 0.385 [0.383-0.464] | 0.604 [0.602-0.618] | 0.536 [0.375-0.580] / 0.602 [0.599-0.618] | - | - | 0.645 [0.616-0.692] / 1.43 [1.30-1.59] / 1.87 [1.84-1.89] | 0 [0-0] | - / - | - | 0.604 [0.602-0.618] | - |
| durable-log-prewritten | - | 3 | 928 [923-928] | 0.012 [0.011-0.012] | 0.300 [0.288-0.335] | 0.387 [0.376-0.429] | 0.544 [0.482-0.833] | 0.354 [0.299-0.372] / 0.390 [0.344-0.437] | - | - | 0.665 [0.652-0.669] / 1.42 [1.41-1.58] / 1.90 [1.71-2.00] | 10 [10-10] | 3.50 [3.35-3.54] / 6.22 [5.93-6.40] | 0.423 [0.397-0.467] | 0.544 [0.482-0.833] | 103 [102-103] / 103 [103-103] |
| durable-log-crate | 32 MiB, background | 3 | 915 [914-916] | 0.014 [0.014-0.015] | 2.92 [2.79-2.99] | 3.50 [3.45-3.97] | 8.80 [6.24-9.54] | 0.406 [0.365-0.419] / 0.505 [0.423-1.11] | 2.92 [2.79-2.99] / 5.03 [4.95-5.39] / 8.80 [6.24-9.54] | 0.303 [0.290-0.304] / 0.697 [0.549-1.11] | 0.762 [0.757-0.776] / 4.75 [4.57-4.94] / 9.70 [6.38-10.2] | 55 [55-55] | - / - | - | - | - |

#### cpu-fsync, bursty

| store | settings | runs | appends/s | p50 | p99 | p99.9 | max | 200 KiB p99 / max | barrier p50 / p99 / max | non-barrier p99 / max | burst of 12 p50 / p99 / max | syncs/s | sync p99 / max | worst append during a sync | worst append outside syncs | exposure p99 / max |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| durable-log-nosync | - | 3 | 869 [862-870] | 0.012 [0.012-0.014] | 3.39 [2.17-5.70] | 51.0 [50.1-51.3] | 73.5 [72.1-98.2] | 20.6 [3.73-27.2] / 48.8 [32.5-62.4] | - | - | 0.709 [0.659-0.719] / 56.1 [53.8-57.0] / 74.9 [72.5-99.3] | 0 [0-0] | - / - | - | 73.5 [72.1-98.2] | - |
| durable-log-prewritten | - | 3 | 873 [859-873] | 0.012 [0.011-0.012] | 3.29 [3.08-4.50] | 54.5 [47.0-62.8] | 82.8 [67.7-104] | 9.52 [2.69-10.2] / 36.1 [22.2-53.5] | - | - | 0.691 [0.652-0.724] / 58.0 [54.2-65.4] / 84.3 [67.8-104] | 10 [9-10] | 196 [174-225] / 232 [210-236] | 67.7 [65.1-104] | 59.4 [31.6-82.8] | 315 [311-363] / 353 [334-413] |
| durable-log-crate | 32 MiB, background | 3 | 549 [533-568] | 0.009 [0.009-0.010] | 131 [113-136] | 259 [243-260] | 398 [363-511] | 22.4 [19.7-33.0] / 78.0 [34.5-92.7] | 131 [113-136] / 324 [308-380] / 398 [363-511] | 8.13 [7.61-9.71] / 93.8 [92.7-99.9] | 1.00 [0.984-1.01] / 313 [309-349] / 600 [508-673] | 13 [12-14] | - / - | - | - | - |

Values are the median of the runs, with [min-max] across runs. Latencies in ms.

### Latency by append kind

The p99 ratio is to the p99 of `durable-log-nosync` in the same cell, mode and rep (median of the reps). "Plain reading" is the target on the plain row; "barrier-inclusive reading" is the target on the all row.

#### quiet, bursty

| store | settings | appends | runs | p50 | p99 | p99.9 | max | p99 / control | p99 vs 100 ms |
|---|---|---|---|---|---|---|---|---|---|
| durable-log-prewritten | - | all | 3 | 0.012 [0.011-0.012] | 0.300 [0.288-0.335] | 0.387 [0.376-0.429] | 0.544 [0.482-0.833] | 1.03 | under |
| durable-log-crate | 32 MiB, background | plain | 3 | 0.014 [0.014-0.014] | 0.303 [0.290-0.304] | 0.394 [0.364-0.399] | 0.697 [0.549-1.11] | 0.98 | under |
| durable-log-crate | 32 MiB, background | barrier | 3 | 2.92 [2.79-2.99] | 5.03 [4.95-5.39] | 8.80 [6.24-9.54] | 8.80 [6.24-9.54] | 16.96 | under |
| durable-log-crate | 32 MiB, background | all | 3 | 0.014 [0.014-0.015] | 2.92 [2.79-2.99] | 3.50 [3.45-3.97] | 8.80 [6.24-9.54] | 9.45 | under |

#### cpu-fsync, bursty

| store | settings | appends | runs | p50 | p99 | p99.9 | max | p99 / control | p99 vs 100 ms |
|---|---|---|---|---|---|---|---|---|---|
| durable-log-prewritten | - | all | 3 | 0.012 [0.011-0.012] | 3.29 [3.08-4.50] | 54.5 [47.0-62.8] | 82.8 [67.7-104] | 0.91 | under |
| durable-log-crate | 32 MiB, background | plain | 3 | 0.009 [0.008-0.009] | 8.13 [7.61-9.71] | 51.3 [46.0-57.3] | 93.8 [92.7-99.9] | 2.86 | under |
| durable-log-crate | 32 MiB, background | barrier | 3 | 131 [113-136] | 324 [308-380] | 398 [363-511] | 398 [363-511] | 95.44 | over |
| durable-log-crate | 32 MiB, background | all | 3 | 0.009 [0.009-0.010] | 131 [113-136] | 259 [243-260] | 398 [363-511] | 40.06 | over |

Latencies in ms: median of the runs, with [min-max]. "p99 vs 100 ms" compares the median p99 with 100 ms.

### Sync timing and spare waits (durable-log-crate, from `Journal::info()`)

Over the measured window. Pass time runs from the capture to the end of the pass's last `fdatasync`. Exposure is per certifying pass: how long its oldest record was visible but not durable. The maxima, and the spare waits since open, include the warm-up.

| cell | mode | settings | runs | MiB/s | passes/s | pass mean / max | exposure mean / max | spare waits | spare wait | spare waits since open | spare wait since open |
|---|---|---|---|---|---|---|---|---|---|---|---|
| quiet | bursty | 32 MiB, background | 3 | 2 [2-2] | 55.2 [54.9-55.4] | 2.49 [2.38-2.56] / 9.39 [8.13-10.6] | 34.6 [34.5-34.7] / 71.8 [70.9-72.0] | 0 [0-0] | 0.000 [0.000-0.000] | 0 [0-0] | 0.000 [0.000-0.000] |
| cpu-fsync | bursty | 32 MiB, background | 3 | 1 [1-1] | 12.8 [11.8-14.1] | 76.1 [69.8-82.3] / 278 [207-284] | 160 [148-172] / 419 [370-536] | 0 [0-0] | 0.000 [0.000-0.000] | 0 [0-0] | 0.000 [0.000-0.000] |

Times in ms: median of the runs, with [min-max].
