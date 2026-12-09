
### Open time

`write` is the `wchar` change of the process across `open` (every thread). `first spare` runs from the start of `open`. `fill rate` is the segment size over `prepare` (explicit prefill). Disk use is allocated blocks.

| state | cell | segment | prefill | tail check | store | runs | open | write MiB | data syncs | dir syncs | first spare | prepare | fill rate MiB/s | disk after open MiB | disk after rollover MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| new | quiet | 4 MiB | - | - | durable-log-v1 | 3 | 19.3 [18.2-21.3] | 6.00 [4.00-7.00] | - | - | - | - | - | - | - |
| new | quiet | 4 MiB | background | probe | durable-log-crate | 3 | 21.6 [20.4-24.6] | 1.00 [1.00-1.00] | - | - | 29.1 [28.9-33.4] | - | - | 5.00 [5.00-5.00] | 9.00 [9.00-9.00] |
| new | quiet | 4 MiB | on-open | probe | durable-log-crate | 3 | 22.6 [21.0-26.9] | 5.00 [5.00-5.00] | - | - | 22.6 [21.0-26.9] | - | - | 5.00 [5.00-5.00] | 9.00 [9.00-9.00] |
| new | quiet | 32 MiB | - | - | durable-log-v1 | 3 | 52.9 [46.5-62.1] | 33.0 [32.0-33.0] | - | - | - | - | - | - | - |
| new | quiet | 32 MiB | background | probe | durable-log-crate | 3 | 17.9 [16.0-32.4] | 1.00 [1.00-1.00] | - | - | 69.9 [59.2-79.6] | - | - | 33.0 [33.0-33.0] | 65.0 [65.0-65.0] |
| new | quiet | 32 MiB | on-open | probe | durable-log-crate | 3 | 69.6 [64.5-85.1] | 33.0 [33.0-33.0] | - | - | 69.7 [64.5-85.1] | - | - | 33.0 [33.0-33.0] | 65.0 [65.0-65.0] |
| new | cpu-fsync | 4 MiB | - | - | durable-log-v1 | 3 | 556 [539-754] | 8.00 [8.00-8.00] | - | - | - | - | - | - | - |
| new | cpu-fsync | 4 MiB | background | probe | durable-log-crate | 3 | 419 [215-561] | 1.00 [1.00-1.00] | - | - | 449 [323-785] | - | - | 5.00 [5.00-5.00] | 9.00 [9.00-9.00] |
| new | cpu-fsync | 4 MiB | on-open | probe | durable-log-crate | 3 | 457 [283-663] | 5.00 [5.00-5.00] | - | - | 457 [283-663] | - | - | 5.00 [5.00-5.00] | 9.00 [9.00-9.00] |
| new | cpu-fsync | 32 MiB | - | - | durable-log-v1 | 3 | 1120 [1070-1543] | 40.0 [40.0-40.0] | - | - | - | - | - | - | - |
| new | cpu-fsync | 32 MiB | background | probe | durable-log-crate | 3 | 348 [303-488] | 1.00 [1.00-1.00] | - | - | 626 [558-1028] | - | - | 33.0 [33.0-33.0] | 65.0 [65.0-65.0] |
| new | cpu-fsync | 32 MiB | on-open | probe | durable-log-crate | 3 | 1140 [490-1381] | 33.0 [33.0-33.0] | - | - | 1140 [490-1381] | - | - | 33.0 [33.0-33.0] | 65.0 [65.0-65.0] |
| clean | quiet | 4 MiB | - | - | durable-log-v1 | 3 | 23.0 [22.7-26.5] | 3.79 [3.79-3.79] | - | - | - | - | - | - | - |
| clean | quiet | 4 MiB | background | probe | durable-log-crate | 3 | 4.74 [4.59-4.81] | 0.00 [0.00-0.00] | - | - | 4.75 [4.61-4.82] | - | - | 9.00 [9.00-9.00] | - |
| clean | quiet | 4 MiB | on-open | probe | durable-log-crate | 3 | 4.63 [4.61-4.77] | 0.00 [0.00-0.00] | - | - | 4.65 [4.62-4.78] | - | - | 9.00 [9.00-9.00] | - |
| clean | quiet | 32 MiB | - | - | durable-log-v1 | 3 | 54.6 [54.1-89.1] | 27.8 [27.8-27.8] | - | - | - | - | - | - | - |
| clean | quiet | 32 MiB | background | probe | durable-log-crate | 3 | 7.01 [5.44-10.6] | 0.00 [0.00-0.00] | - | - | 51.8 [48.3-71.1] | - | - | 65.0 [65.0-65.0] | - |
| clean | quiet | 32 MiB | on-open | probe | durable-log-crate | 3 | 46.8 [39.5-60.3] | 32.0 [32.0-32.0] | - | - | 46.8 [39.6-60.3] | - | - | 65.0 [65.0-65.0] | - |
| clean | cpu-fsync | 4 MiB | - | - | durable-log-v1 | 3 | 728 [489-833] | 3.79 [3.79-3.79] | - | - | - | - | - | - | - |
| clean | cpu-fsync | 4 MiB | background | probe | durable-log-crate | 3 | 193 [174-308] | 0.00 [0.00-0.00] | - | - | 193 [174-308] | - | - | 9.00 [9.00-9.00] | - |
| clean | cpu-fsync | 4 MiB | on-open | probe | durable-log-crate | 3 | 225 [181-239] | 0.00 [0.00-0.00] | - | - | 225 [181-239] | - | - | 9.00 [9.00-9.00] | - |
| clean | cpu-fsync | 32 MiB | - | - | durable-log-v1 | 3 | 751 [717-1272] | 27.8 [27.8-27.8] | - | - | - | - | - | - | - |
| clean | cpu-fsync | 32 MiB | background | probe | durable-log-crate | 3 | 170 [103-175] | 3.00 [0.00-5.00] | - | - | 641 [349-679] | - | - | 65.0 [65.0-65.0] | - |
| clean | cpu-fsync | 32 MiB | on-open | probe | durable-log-crate | 3 | 742 [323-825] | 32.0 [32.0-32.0] | - | - | 742 [323-825] | - | - | 65.0 [65.0-65.0] | - |
| crash-kill | quiet | 4 MiB | - | - | durable-log-v1 | 3 | 22.0 [19.9-22.2] | 8.00 [8.00-8.00] | - | - | - | - | - | - | - |
| crash-kill | quiet | 4 MiB | background | probe | durable-log-crate | 3 | 24.1 [22.1-25.7] | 5.00 [5.00-5.00] | - | - | 33.6 [30.5-34.1] | - | - | 9.00 [9.00-9.00] | - |
| crash-kill | quiet | 4 MiB | on-open | probe | durable-log-crate | 3 | 33.9 [33.8-37.1] | 9.00 [9.00-9.00] | - | - | 33.9 [33.8-37.1] | - | - | 9.00 [9.00-9.00] | - |
| crash-kill | quiet | 32 MiB | - | - | durable-log-v1 | 3 | 59.4 [58.0-61.4] | 32.0 [32.0-32.0] | - | - | - | - | - | - | - |
| crash-kill | quiet | 32 MiB | background | probe | durable-log-crate | 3 | 64.6 [60.0-68.1] | 33.0 [33.0-33.0] | - | - | 103 [97.6-109] | - | - | 65.0 [65.0-65.0] | - |
| crash-kill | quiet | 32 MiB | on-open | probe | durable-log-crate | 3 | 101 [100-103] | 65.0 [65.0-65.0] | - | - | 101 [100-103] | - | - | 65.0 [65.0-65.0] | - |
| crash-kill | cpu-fsync | 4 MiB | - | - | durable-log-v1 | 3 | 658 [35.4-783] | 4.00 [4.00-8.00] | - | - | - | - | - | - | - |
| crash-kill | cpu-fsync | 4 MiB | background | probe | durable-log-crate | 3 | 776 [758-1222] | 4.14 [4.14-5.00] | - | - | 939 [800-1439] | - | - | 9.00 [9.00-9.00] | - |
| crash-kill | cpu-fsync | 4 MiB | on-open | probe | durable-log-crate | 3 | 880 [798-948] | 8.14 [8.14-9.00] | - | - | 880 [798-948] | - | - | 9.00 [9.00-9.00] | - |
| crash-kill | cpu-fsync | 32 MiB | - | - | durable-log-v1 | 3 | 728 [586-787] | 32.0 [32.0-32.0] | - | - | - | - | - | - | - |
| crash-kill | cpu-fsync | 32 MiB | background | probe | durable-log-crate | 3 | 816 [328-1073] | 32.1 [32.1-35.1] | - | - | 1713 [583-1744] | - | - | 65.0 [65.0-65.0] | - |
| crash-kill | cpu-fsync | 32 MiB | on-open | probe | durable-log-crate | 3 | 1364 [590-1368] | 64.1 [64.1-64.1] | - | - | 1364 [590-1368] | - | - | 65.0 [65.0-65.0] | - |
| crash-long-tail | quiet | 4 MiB | background | probe | durable-log-crate | 3 | 17.6 [17.5-17.7] | 5.00 [5.00-5.00] | - | - | 26.2 [26.1-26.3] | - | - | 9.00 [9.00-9.00] | - |
| crash-long-tail | quiet | 4 MiB | on-open | probe | durable-log-crate | 3 | 24.5 [23.7-26.1] | 9.00 [9.00-9.00] | - | - | 24.6 [23.7-26.1] | - | - | 9.00 [9.00-9.00] | - |
| crash-long-tail | quiet | 32 MiB | background | probe | durable-log-crate | 3 | 61.5 [58.3-62.0] | 33.0 [33.0-33.0] | - | - | 97.0 [94.5-103] | - | - | 65.0 [65.0-65.0] | - |
| crash-long-tail | quiet | 32 MiB | on-open | probe | durable-log-crate | 3 | 106 [95.5-106] | 65.0 [65.0-65.0] | - | - | 106 [95.5-106] | - | - | 65.0 [65.0-65.0] | - |
| crash-long-tail | cpu-fsync | 4 MiB | background | probe | durable-log-crate | 3 | 815 [809-1082] | 5.00 [5.00-5.00] | - | - | 1012 [1001-1275] | - | - | 9.00 [9.00-9.00] | - |
| crash-long-tail | cpu-fsync | 4 MiB | on-open | probe | durable-log-crate | 3 | 938 [836-1224] | 9.00 [9.00-9.00] | - | - | 938 [836-1224] | - | - | 9.00 [9.00-9.00] | - |
| crash-long-tail | cpu-fsync | 32 MiB | background | probe | durable-log-crate | 3 | 945 [482-1431] | 33.0 [33.0-33.0] | - | - | 1563 [723-2360] | - | - | 65.0 [65.0-65.0] | - |
| crash-long-tail | cpu-fsync | 32 MiB | on-open | probe | durable-log-crate | 3 | 916 [597-1149] | 65.0 [65.0-65.0] | - | - | 916 [597-1149] | - | - | 65.0 [65.0-65.0] | - |
| crash-short-tail | quiet | 4 MiB | background | probe | durable-log-crate | 3 | 18.4 [18.3-19.7] | 5.00 [5.00-5.00] | - | - | 26.9 [26.8-28.1] | - | - | 9.00 [9.00-9.00] | - |
| crash-short-tail | quiet | 4 MiB | on-open | probe | durable-log-crate | 3 | 26.9 [25.2-29.2] | 9.00 [9.00-9.00] | - | - | 26.9 [25.2-29.2] | - | - | 9.00 [9.00-9.00] | - |
| crash-short-tail | quiet | 32 MiB | background | probe | durable-log-crate | 3 | 32.3 [24.4-33.4] | 22.5 [8.24-22.7] | - | - | 69.6 [61.0-71.8] | - | - | 65.0 [65.0-65.0] | - |
| crash-short-tail | quiet | 32 MiB | on-open | probe | durable-log-crate | 3 | 71.7 [65.5-73.8] | 54.7 [54.6-65.0] | - | - | 71.8 [65.5-73.9] | - | - | 65.0 [65.0-65.0] | - |
| crash-short-tail | cpu-fsync | 4 MiB | background | probe | durable-log-crate | 3 | 953 [949-1164] | 5.00 [5.00-5.00] | - | - | 1158 [1004-1426] | - | - | 9.00 [9.00-9.00] | - |
| crash-short-tail | cpu-fsync | 4 MiB | on-open | probe | durable-log-crate | 3 | 1298 [1073-1414] | 9.00 [9.00-9.00] | - | - | 1298 [1073-1414] | - | - | 9.00 [9.00-9.00] | - |
| crash-short-tail | cpu-fsync | 32 MiB | background | probe | durable-log-crate | 3 | 745 [391-1840] | 33.0 [33.0-33.0] | - | - | 1267 [671-2889] | - | - | 65.0 [65.0-65.0] | - |
| crash-short-tail | cpu-fsync | 32 MiB | on-open | probe | durable-log-crate | 3 | 1307 [652-1621] | 65.0 [65.0-65.0] | - | - | 1307 [652-1621] | - | - | 65.0 [65.0-65.0] | - |

Times in ms: median of the runs, with [min-max]. `-`: not measured for this store, state or build.
