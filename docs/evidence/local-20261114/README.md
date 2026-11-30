# Windows benchmark records

These files come from the final Windows run, `results/20261114T101820Z/`. See the [validation notes](../../validation.md) and [environment](../../environment.md) for the workload, versions, and timing boundaries.

| File | Contents |
| --- | --- |
| [etl_runs.csv](etl_runs.csv) | Nine ETL runs, with three new Spark processes at each of three input sizes |
| [query_runs.csv](query_runs.csv) | 240 timed SQL runs across three time windows, two zone filters, and two implementations, with correctness checks |
| [config.json](config.json) | Software versions, Spark settings, source hash, and database cache conditions |
| [dataset.json](dataset.json) | Measured sample, source checksums, and published batch metadata |
| [data_manifest.json](data_manifest.json), [sample_manifests/](sample_manifests/) | TLC input files and deterministic sample metadata |
| [spatial_checks.json](spatial_checks.json) | Zone IDs returned for two places at three radii |
| [summary.md](summary.md) | SQL p50 and p95 by time window and zone filter |
| [provenance.json](provenance.json) | Original checksums and path substitutions |

The samples contain 97,866, 489,138, and 978,281 input rows, with 94,876, 473,880, and 947,427 accepted trips. Spark ran in `local[2]` mode. The dashboard was stopped during timing, while the workstation's background activity was uncontrolled. SQL used naturally warmed database caches and bypassed the dashboard cache.

![Median Spark stage times by input size](figures/etl_scaling.png)

![SQL latency by time window and zone filter](figures/query_latency.png)

The whole-window, all-zone query on the largest sample had a p50 of 697.0 ms from detail rows and 49.7 ms from hourly aggregates. The group-specific source hashes refer to the code used for these runs. The full local result directory also contains the query plans and ETL logs.
