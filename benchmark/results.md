# pandas vs PySpark

Calendar snapshot 2026-09-22: 11,286,530 rows, 3 MB Parquet. Median of 5 runs, reading the file included.

| Question | pandas (s) | PySpark (s) | PySpark first run (s) |
|---|---|---|---|
| Availability rate per month | 0.33 | 1.03 | 3.04 |
| Open nights per listing | 0.24 | 0.79 | 0.81 |
| Join listings, rate per neighbourhood | 0.96 | 1.08 | 1.27 |
| Engine startup | - | 3.20 | - |
| Peak RAM (MB) | 2,924 | 1,225 | - |

Machine: 28 CPU threads, 15.5 GB RAM visible to Linux. Python 3.14.4, pandas 3.1.2, PySpark 4.3.0 in local mode (one machine, not a cluster). Spark read the calendar file in 1 partition(s).
