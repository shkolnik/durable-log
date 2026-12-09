
### Open time

`write` is the `wchar` change of the process across `open` (every thread). `first spare` runs from the start of `open`. `fill rate` is the segment size over `prepare` (explicit prefill). Disk use is allocated blocks.

| state | cell | segment | prefill | tail check | store | runs | open | write MiB | data syncs | dir syncs | first spare | prepare | fill rate MiB/s | disk after open MiB | disk after rollover MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| new | quiet | 4 MiB | background | probe | durable-log-crate | 1 | 69.5 | 1.00 | 4 | 4 | 102 | - | - | 5.00 | 9.00 |
| new | quiet | 4 MiB | on-open | probe | durable-log-crate | 1 | 78.2 | 5.00 | 5 | 5 | 78.3 | - | - | 5.00 | 9.00 |
| new | quiet | 32 MiB | background | probe | durable-log-crate | 1 | 99.2 | 1.00 | 4 | 4 | 193 | - | - | 33.0 | 65.0 |
| new | quiet | 32 MiB | on-open | probe | durable-log-crate | 1 | 200 | 33.0 | 8 | 5 | 200 | - | - | 33.0 | 65.0 |
| clean | quiet | 4 MiB | background | probe | durable-log-crate | 1 | 17.8 | 0.00 | 1 | 2 | 17.8 | - | - | 9.00 | - |
| clean | quiet | 4 MiB | on-open | probe | durable-log-crate | 1 | 12.9 | 0.00 | 1 | 2 | 12.9 | - | - | 9.00 | - |
| clean | quiet | 32 MiB | background | probe | durable-log-crate | 1 | 19.9 | 0.00 | 1 | 2 | 132 | - | - | 65.0 | - |
| clean | quiet | 32 MiB | on-open | probe | durable-log-crate | 1 | 167 | 32.0 | 5 | 3 | 167 | - | - | 65.0 | - |
| crash-kill | quiet | 4 MiB | background | probe | durable-log-crate | 1 | 76.2 | 5.00 | 6 | 6 | 98.0 | - | - | 9.00 | - |
| crash-kill | quiet | 4 MiB | on-open | probe | durable-log-crate | 1 | 65.4 | 9.00 | 7 | 7 | 65.5 | - | - | 9.00 | - |
| crash-kill | quiet | 32 MiB | background | probe | durable-log-crate | 1 | 139 | 32.1 | 6 | 6 | 269 | - | - | 65.0 | - |
| crash-kill | quiet | 32 MiB | on-open | probe | durable-log-crate | 1 | 294 | 64.1 | 10 | 7 | 294 | - | - | 65.0 | - |
| crash-long-tail | quiet | 4 MiB | background | probe | durable-log-crate | 1 | 35.2 | 5.00 | 6 | 6 | 60.1 | - | - | 9.00 | - |
| crash-long-tail | quiet | 4 MiB | on-open | probe | durable-log-crate | 1 | 57.1 | 9.00 | 7 | 7 | 57.1 | - | - | 9.00 | - |
| crash-long-tail | quiet | 32 MiB | background | probe | durable-log-crate | 1 | 130 | 33.0 | 6 | 6 | 232 | - | - | 65.0 | - |
| crash-long-tail | quiet | 32 MiB | on-open | probe | durable-log-crate | 1 | 267 | 65.0 | 10 | 7 | 267 | - | - | 65.0 | - |
| crash-short-tail | quiet | 4 MiB | background | probe | durable-log-crate | 1 | 44.0 | 5.00 | 6 | 6 | 57.8 | - | - | 9.00 | - |
| crash-short-tail | quiet | 4 MiB | on-open | probe | durable-log-crate | 1 | 60.3 | 9.00 | 7 | 7 | 60.3 | - | - | 9.00 | - |
| crash-short-tail | quiet | 32 MiB | background | probe | durable-log-crate | 1 | 105 | 33.0 | 6 | 6 | 223 | - | - | 65.0 | - |
| crash-short-tail | quiet | 32 MiB | on-open | probe | durable-log-crate | 1 | 193 | 65.0 | 10 | 7 | 193 | - | - | 65.0 | - |

Times in ms: median of the runs, with [min-max]. `-`: not measured for this store, state or build.
