
#### guest-btrfs, bursty

| store | settings | runs | appends/s | p50 | p99 | p99.9 | max | 200 KiB p99 / max | barrier p50 / p99 / max | non-barrier p99 / max | burst of 12 p50 / p99 / max | syncs/s | sync p99 / max | worst append during a sync | worst append outside syncs | exposure p99 / max |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| durable-log-bare | - | 3 | 915 [914-915] | 0.068 [0.061-0.073] | 0.387 [0.380-0.393] | 1.21 [0.613-1.22] | 2.07 [1.03-2.26] | 0.450 [0.414-0.558] / 0.618 [0.560-0.963] | - | - | 1.21 [1.10-1.26] / 2.86 [2.18-3.21] / 4.37 [2.60-4.84] | 10 [10-10] | 16.4 [16.0-16.8] / 17.5 [16.6-17.7] | 2.07 [1.03-2.12] | 0.686 [0.671-2.26] | 114 [113-115] / 115 [115-116] |
| durable-log-prewritten | - | 3 | 917 [914-917] | 0.059 [0.059-0.064] | 0.385 [0.380-0.389] | 1.19 [1.09-1.55] | 2.91 [2.01-2.92] | 0.498 [0.484-0.509] / 1.44 [1.38-1.51] | - | - | 1.14 [1.09-1.24] / 2.88 [2.49-2.97] / 4.17 [3.35-4.22] | 10 [10-10] | 16.8 [16.5-17.0] / 17.3 [16.7-23.0] | 2.91 [2.01-2.92] | 0.665 [0.653-0.956] | 115 [113-115] / 116 [115-116] |

#### guest-btrfs-nocow, bursty

| store | settings | runs | appends/s | p50 | p99 | p99.9 | max | 200 KiB p99 / max | barrier p50 / p99 / max | non-barrier p99 / max | burst of 12 p50 / p99 / max | syncs/s | sync p99 / max | worst append during a sync | worst append outside syncs | exposure p99 / max |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| durable-log-bare | - | 3 | 914 [914-915] | 0.072 [0.058-0.074] | 0.392 [0.389-0.395] | 1.11 [0.930-1.36] | 2.50 [2.44-2.75] | 0.410 [0.383-0.608] / 0.498 [0.434-0.959] | - | - | 1.24 [1.16-1.31] / 2.86 [2.35-2.90] / 4.18 [3.80-4.60] | 10 [10-10] | 16.4 [15.2-17.0] / 17.8 [17.3-18.3] | 2.50 [2.44-2.75] | 0.893 [0.765-1.60] | 114 [112-114] / 114 [113-116] |
| durable-log-prewritten | - | 3 | 915 [915-917] | 0.064 [0.056-0.067] | 0.388 [0.374-0.394] | 0.817 [0.694-0.967] | 1.83 [1.57-2.07] | 0.404 [0.383-0.581] / 0.729 [0.516-1.07] | - | - | 1.19 [1.05-1.24] / 2.61 [2.11-2.61] / 3.39 [2.43-4.54] | 10 [10-10] | 16.3 [15.8-16.9] / 16.9 [16.8-19.2] | 1.83 [1.57-2.07] | 0.830 [0.560-1.16] | 113 [112-113] / 115 [114-115] |

#### guest-ext4, bursty

| store | settings | runs | appends/s | p50 | p99 | p99.9 | max | 200 KiB p99 / max | barrier p50 / p99 / max | non-barrier p99 / max | burst of 12 p50 / p99 / max | syncs/s | sync p99 / max | worst append during a sync | worst append outside syncs | exposure p99 / max |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| durable-log-crate | 32 MiB, background | 3 | 911 [910-912] | 0.060 [0.059-0.060] | 2.52 [2.48-2.69] | 3.51 [3.32-3.51] | 5.13 [4.89-5.94] | 0.786 [0.639-0.797] / 0.809 [0.654-0.838] | 2.52 [2.48-2.69] / 4.42 [4.32-4.43] / 5.13 [4.89-5.94] | 0.357 [0.307-0.394] / 0.809 [0.696-4.25] | 1.03 [0.965-1.10] / 4.63 [4.40-4.90] / 6.26 [5.71-6.84] | 55 [55-55] | - / - | - | - | - |

#### guest-ext4-fsync, bursty

| store | settings | runs | appends/s | p50 | p99 | p99.9 | max | 200 KiB p99 / max | barrier p50 / p99 / max | non-barrier p99 / max | burst of 12 p50 / p99 / max | syncs/s | sync p99 / max | worst append during a sync | worst append outside syncs | exposure p99 / max |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| durable-log-crate | 32 MiB, background | 3 | 389 [364-426] | 0.037 [0.036-0.037] | 216 [184-249] | 437 [356-487] | 630 [492-692] | 102 [70.3-166] / 166 [114-231] | 213 [180-249] / 515 [449-599] / 630 [492-692] | 58.6 [57.3-59.7] / 231 [194-277] | 1.15 [1.11-1.16] / 643 [511-693] / 885 [807-979] | 8 [8-10] | - / - | - | - | - |

#### guest-overlay, bursty

| store | settings | runs | appends/s | p50 | p99 | p99.9 | max | 200 KiB p99 / max | barrier p50 / p99 / max | non-barrier p99 / max | burst of 12 p50 / p99 / max | syncs/s | sync p99 / max | worst append during a sync | worst append outside syncs | exposure p99 / max |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| durable-log-crate | 32 MiB, background | 3 | 910 [910-911] | 0.060 [0.059-0.060] | 2.59 [2.54-2.61] | 3.35 [3.30-3.38] | 5.15 [4.85-5.80] | 0.689 [0.683-0.702] / 0.738 [0.734-0.799] | 2.59 [2.54-2.61] / 3.86 [3.74-4.02] / 5.15 [4.85-5.80] | 0.359 [0.357-0.379] / 1.04 [0.734-1.05] | 1.03 [1.02-1.04] / 4.67 [4.51-4.74] / 6.26 [6.18-6.97] | 55 [55-55] | - / - | - | - | - |

#### guest-overlay-fsync, bursty

| store | settings | runs | appends/s | p50 | p99 | p99.9 | max | 200 KiB p99 / max | barrier p50 / p99 / max | non-barrier p99 / max | burst of 12 p50 / p99 / max | syncs/s | sync p99 / max | worst append during a sync | worst append outside syncs | exposure p99 / max |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| durable-log-crate | 32 MiB, background | 3 | 379 [355-387] | 0.038 [0.035-0.040] | 231 [211-248] | 460 [453-544] | 664 [605-710] | 90.8 [89.7-102] / 126 [106-140] | 230 [205-247] / 564 [509-616] / 664 [605-710] | 65.8 [60.5-81.5] / 218 [165-247] | 1.28 [1.07-1.52] / 567 [563-622] / 930 [784-1081] | 9 [8-9] | - / - | - | - | - |

Values are the median of the runs, with [min-max] across runs. Latencies in ms.

### Latency by append kind

The p99 ratio is to the p99 of `durable-log-nosync` in the same cell, mode and rep (median of the reps). "Plain reading" is the target on the plain row; "barrier-inclusive reading" is the target on the all row.

#### guest-btrfs, bursty

| store | settings | appends | runs | p50 | p99 | p99.9 | max | p99 / control | p99 vs 100 ms |
|---|---|---|---|---|---|---|---|---|---|
| durable-log-bare | - | all | 3 | 0.068 [0.061-0.073] | 0.387 [0.380-0.393] | 1.21 [0.613-1.22] | 2.07 [1.03-2.26] | - | under |
| durable-log-prewritten | - | all | 3 | 0.059 [0.059-0.064] | 0.385 [0.380-0.389] | 1.19 [1.09-1.55] | 2.91 [2.01-2.92] | - | under |

#### guest-btrfs-nocow, bursty

| store | settings | appends | runs | p50 | p99 | p99.9 | max | p99 / control | p99 vs 100 ms |
|---|---|---|---|---|---|---|---|---|---|
| durable-log-bare | - | all | 3 | 0.072 [0.058-0.074] | 0.392 [0.389-0.395] | 1.11 [0.930-1.36] | 2.50 [2.44-2.75] | - | under |
| durable-log-prewritten | - | all | 3 | 0.064 [0.056-0.067] | 0.388 [0.374-0.394] | 0.817 [0.694-0.967] | 1.83 [1.57-2.07] | - | under |

#### guest-ext4, bursty

| store | settings | appends | runs | p50 | p99 | p99.9 | max | p99 / control | p99 vs 100 ms |
|---|---|---|---|---|---|---|---|---|---|
| durable-log-crate | 32 MiB, background | plain | 3 | 0.060 [0.059-0.060] | 0.357 [0.307-0.394] | 0.569 [0.522-0.601] | 0.809 [0.696-4.25] | - | under |
| durable-log-crate | 32 MiB, background | barrier | 3 | 2.52 [2.48-2.69] | 4.42 [4.32-4.43] | 5.13 [4.89-5.94] | 5.13 [4.89-5.94] | - | under |
| durable-log-crate | 32 MiB, background | all | 3 | 0.060 [0.059-0.060] | 2.52 [2.48-2.69] | 3.51 [3.32-3.51] | 5.13 [4.89-5.94] | - | under |

#### guest-ext4-fsync, bursty

| store | settings | appends | runs | p50 | p99 | p99.9 | max | p99 / control | p99 vs 100 ms |
|---|---|---|---|---|---|---|---|---|---|
| durable-log-crate | 32 MiB, background | plain | 3 | 0.035 [0.034-0.035] | 58.6 [57.3-59.7] | 147 [144-164] | 231 [194-277] | - | under |
| durable-log-crate | 32 MiB, background | barrier | 3 | 213 [180-249] | 515 [449-599] | 630 [492-692] | 630 [492-692] | - | over |
| durable-log-crate | 32 MiB, background | all | 3 | 0.037 [0.036-0.037] | 216 [184-249] | 437 [356-487] | 630 [492-692] | - | over |

#### guest-overlay, bursty

| store | settings | appends | runs | p50 | p99 | p99.9 | max | p99 / control | p99 vs 100 ms |
|---|---|---|---|---|---|---|---|---|---|
| durable-log-crate | 32 MiB, background | plain | 3 | 0.060 [0.059-0.060] | 0.359 [0.357-0.379] | 0.559 [0.544-0.570] | 1.04 [0.734-1.05] | - | under |
| durable-log-crate | 32 MiB, background | barrier | 3 | 2.59 [2.54-2.61] | 3.86 [3.74-4.02] | 5.15 [4.85-5.80] | 5.15 [4.85-5.80] | - | under |
| durable-log-crate | 32 MiB, background | all | 3 | 0.060 [0.059-0.060] | 2.59 [2.54-2.61] | 3.35 [3.30-3.38] | 5.15 [4.85-5.80] | - | under |

#### guest-overlay-fsync, bursty

| store | settings | appends | runs | p50 | p99 | p99.9 | max | p99 / control | p99 vs 100 ms |
|---|---|---|---|---|---|---|---|---|---|
| durable-log-crate | 32 MiB, background | plain | 3 | 0.036 [0.034-0.039] | 65.8 [60.5-81.5] | 159 [144-166] | 218 [165-247] | - | under |
| durable-log-crate | 32 MiB, background | barrier | 3 | 230 [205-247] | 564 [509-616] | 664 [605-710] | 664 [605-710] | - | over |
| durable-log-crate | 32 MiB, background | all | 3 | 0.038 [0.035-0.040] | 231 [211-248] | 460 [453-544] | 664 [605-710] | - | over |

Latencies in ms: median of the runs, with [min-max]. "p99 vs 100 ms" compares the median p99 with 100 ms.

### Sync timing and spare waits (durable-log-crate, from `Journal::info()`)

Over the measured window. Pass time runs from the capture to the end of the pass's last `fdatasync`. Exposure is per certifying pass: how long its oldest record was visible but not durable. The maxima, and the spare waits since open, include the warm-up.

| cell | mode | settings | runs | MiB/s | passes/s | pass mean / max | exposure mean / max | spare waits | spare wait | spare waits since open | spare wait since open |
|---|---|---|---|---|---|---|---|---|---|---|---|
| guest-ext4 | bursty | 32 MiB, background | 3 | 2 [2-2] | 55.2 [54.7-55.3] | 1.97 [1.96-2.06] / 6.11 [4.82-15.2] | 34.2 [34.1-34.6] / 73.1 [72.3-78.7] | 0 [0-0] | 0.000 [0.000-0.000] | 0 [0-0] | 0.000 [0.000-0.000] |
| guest-ext4-fsync | bursty | 32 MiB, background | 3 | 1 [1-1] | 7.87 [7.67-10.1] | 104 [85.6-108] / 341 [315-403] | 268 [208-275] / 683 [544-741] | 0 [0-0] | 1081 [0.000-1232] | 1 [1-1] | 1081 [325-1232] |
| guest-overlay | bursty | 32 MiB, background | 3 | 2 [2-2] | 55.3 [55.0-55.5] | 2.02 [1.98-2.02] / 6.66 [5.87-8.37] | 34.3 [33.9-34.3] / 84.8 [78.8-88.9] | 0 [0-0] | 0.000 [0.000-0.000] | 0 [0-0] | 0.000 [0.000-0.000] |
| guest-overlay-fsync | bursty | 32 MiB, background | 3 | 1 [1-1] | 8.60 [7.93-9.00] | 101 [96.5-108] / 460 [459-479] | 251 [248-278] / 676 [658-710] | 0 [0-0] | 0.000 [0.000-0.000] | 0 [0-1] | 0.000 [0.000-252] |

Times in ms: median of the runs, with [min-max].

### Open time

`write` is the `wchar` change of the process across `open` (every thread). `first spare` runs from the start of `open`. `fill rate` is the segment size over `prepare` (explicit prefill). Disk use is allocated blocks.

| state | cell | segment | prefill | tail check | store | runs | open | write MiB | data syncs | dir syncs | first spare | prepare | fill rate MiB/s | disk after open MiB | disk after rollover MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| clean | guest-ext4-cold | 4 MiB | background | probe | durable-log-crate | 3 | 11.9 [10.7-15.5] | 0.00 [0.00-0.00] | 1 [1-1] | 2 [2-2] | 11.9 [10.7-15.5] | - | - | 9.00 [9.00-9.00] | - |
| clean | guest-ext4-cold | 4 MiB | background | scan | durable-log-crate | 3 | 20.6 [19.7-21.6] | 0.00 [0.00-0.00] | 1 [1-1] | 2 [2-2] | 20.7 [19.7-21.6] | - | - | 9.00 [9.00-9.00] | - |
| clean | guest-ext4-cold | 32 MiB | background | probe | durable-log-crate | 3 | 12.4 [11.2-12.9] | 0.00 [0.00-0.00] | 1 [1-1] | 2 [2-2] | 70.2 [12.4-100] | - | - | 65.0 [65.0-65.0] | - |
| clean | guest-ext4-cold | 32 MiB | background | scan | durable-log-crate | 3 | 96.8 [64.4-98.1] | 0.00 [0.00-0.00] | 1 [1-1] | 2 [2-2] | 98.1 [96.8-109] | - | - | 65.0 [65.0-65.0] | - |

Times in ms: median of the runs, with [min-max]. `-`: not measured for this store, state or build.
