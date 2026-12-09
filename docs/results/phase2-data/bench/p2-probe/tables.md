
### Open time

`write` is the `wchar` change of the process across `open` (every thread). `first spare` runs from the start of `open`. `fill rate` is the segment size over `prepare` (explicit prefill). Disk use is allocated blocks.

| state | cell | segment | prefill | tail check | store | runs | open | write MiB | data syncs | dir syncs | first spare | prepare | fill rate MiB/s | disk after open MiB | disk after rollover MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| clean | quiet | 4 MiB | background | probe | durable-log-crate | 3 | 8.87 [7.22-21.3] | 0.00 [0.00-0.00] | 1 [1-1] | 2 [2-2] | 8.89 [7.23-21.3] | - | - | 9.00 [9.00-9.00] | - |
| clean | quiet | 4 MiB | background | scan | durable-log-crate | 3 | 12.2 [12.2-12.3] | 0.00 [0.00-0.00] | 1 [1-1] | 2 [2-2] | 12.2 [12.2-12.3] | - | - | 9.00 [9.00-9.00] | - |
| clean | quiet | 32 MiB | background | probe | durable-log-crate | 3 | 8.73 [8.40-16.8] | 0.00 [0.00-0.00] | 1 [1-1] | 2 [2-2] | 76.2 [72.0-77.7] | - | - | 65.0 [65.0-65.0] | - |
| clean | quiet | 32 MiB | background | scan | durable-log-crate | 3 | 50.9 [48.5-56.0] | 0.00 [0.00-0.00] | 1 [1-1] | 2 [2-2] | 118 [116-123] | - | - | 65.0 [65.0-65.0] | - |

Times in ms: median of the runs, with [min-max]. `-`: not measured for this store, state or build.
