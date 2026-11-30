# EC2 cluster and query trial records

These files come from the three-host experiment on 2026-11-15. See the [experiment notes](../../AWS_EXPERIMENT_RESULTS.md) for the setup, analysis, and timing definitions.

| File | Contents |
| --- | --- |
| [cluster_runs.csv](cluster_runs.csv) | Six measured runs and two successful warm-ups. The summary excludes warm-ups. |
| [cluster_summary.json](cluster_summary.json) | Median and min–max range for each set of three runs. |
| [query_runs.csv](query_runs.csv) | 240 timed SQL queries, all with matching results. |
| [query_summary.md](query_summary.md) and [query_summary.json](query_summary.json) | p50 and p95 by query window, zone filter, and implementation. |
| `trials/<trial_id>/` | Run settings, pipeline report, and Spark task counts by host. |
| [inventory.json](inventory.json) | EC2 instance IDs, roles, and addresses at the time of the test. |
| [figures/](figures/) | Spark scaling, SQL latency, and task-host plots. |
| [browser/](browser/) and [demo.webm](demo.webm) | Dashboard captures, browser checks, and a cloud demo recording. |
| [provenance.json](provenance.json) | SHA-256 values for the original archive and the files in this snapshot. |

The full event logs and host environment records are in the local `results/aws-20261115/` directory.
