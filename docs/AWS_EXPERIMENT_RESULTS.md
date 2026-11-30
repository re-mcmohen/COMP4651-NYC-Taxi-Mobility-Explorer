# Three-host EC2 experiment

On 2026-11-15 we ran the January 2024 pipeline on three EC2 instances. Spark read **2,964,624** rows and published **2,870,059** valid trips, matching the Windows run. We measured one and two Spark workers, then benchmarked detail and pre-aggregated SQL on the published dataset.

## Environment

Each instance was a `t2.medium` (2 vCPU, 4 GiB RAM, 30 GiB gp3) running Ubuntu 24.04.5 LTS x86-64 in `us-east-1a`. The control host ran the Spark master and driver, PostGIS, NFS, and Streamlit. The other two hosts ran one worker each. The [instance inventory](evidence/aws-20261115/inventory.json) records the instance IDs and addresses.

We used Spark 4.0.1, Python 3.13.7 in the container, Java 17, Docker 29.9.3, and Compose v5.7.1. The ETL image ID matched on all three hosts. Each worker advertised 2 GiB and ran a two-core executor with a 1 GiB heap. The driver used a 1 GiB heap. Both setups used eight shuffle partitions and two JDBC write partitions. The workers mounted the control host's NFS share with `actimeo=0,lookupcache=none`.

## One versus two Spark workers

The input, storage, database, and per-executor settings stayed fixed. After one successful warm-up per setup, we ran six fresh Spark applications in worker order **1, 2, 2, 1, 1, 2**. All six passed the database reconciliation and task-host checks.

| Metric | One worker, two cores | Two workers, four cores |
| --- | ---: | ---: |
| Cleaning and aggregation, including input I/O | **19.620 s** | **16.641 s** |
| Cleaning and aggregation range | 19.590–20.083 s | 16.497–16.968 s |
| Spark startup through publication | **70.237 s** | **61.993 s** |
| Spark startup | 8.406 s | 8.553 s |
| Parquet write | 5.842 s | 4.774 s |
| JDBC write | 15.722 s | 13.824 s |
| Reconciliation and publication | 20.424 s | 18.536 s |

Times are medians of three runs, except for the range. Each phase was summarized independently. Adding a worker cut cleaning and aggregation time by 15.2%, a 1.179× speedup and about 59% parallel efficiency. Time from startup through publication fell by 11.7%. That interval excludes Python imports, the input checksum, post-publication ANALYZE, report output, and JVM shutdown. The CSV also records full process wall time.

The driver startup and database publication phases still accounted for much of the runtime. NFS and PostgreSQL shared the control host, and this experiment did not isolate storage or network time.

![Median Spark and end-to-end times with min–max ranges](evidence/aws-20261115/figures/cluster_scaling.png)

[Per-run timings](evidence/aws-20261115/cluster_runs.csv) · [Summary statistics](evidence/aws-20261115/cluster_summary.json)

### Where Spark tasks ran

The event log for the last two-worker trial, `20261115T073055018280Z`, records 28 successful tasks on each worker host. This verifies execution on both instances. Task counts alone do not measure CPU utilization or how long each host worked.

![Successful tasks by worker host](evidence/aws-20261115/figures/worker_tasks.png)

[Task-host record](evidence/aws-20261115/trials/20261115T073055018280Z/worker_evidence.json)

## Detail versus hourly pre-aggregated SQL

We used the final published full-month batch. Three time windows, two zone filters, two implementations, and 20 repeats yielded 240 timed queries. Each case had three warm-ups and all results passed equivalence checks. Timing covered execution and complete result fetching on a single database connection, with naturally warmed PostgreSQL caches and the Streamlit cache bypassed.

| All-zone query window | Detail GROUP BY p50 (ms) | Pre-aggregated SUM p50 (ms) | Detail / pre-aggregated |
| --- | ---: | ---: | ---: |
| January 1, 12:00–13:00 | 2.095 | 0.655 | 3.20× |
| January 1, all day | 48.619 | 2.991 | 16.26× |
| All of January | 1,970.211 | 74.655 | 26.39× |

The whole-month query gained the most from pre-aggregation. Each query filtered on the current dataset ID. The physical tables also held earlier trial datasets, so their sizes do not measure the storage cost of one batch. The p95 values describe these runs under the measured conditions.

![SQL latency by query window](evidence/aws-20261115/figures/query_latency.png)

[Per-query timings](evidence/aws-20261115/query_runs.csv) · [Query summary](evidence/aws-20261115/query_summary.md)

## Evidence and limits

- The [experiment snapshot](evidence/aws-20261115/README.md) links to the figures, trial configs, task-host records, browser captures, and demo recording. Browser checks covered all four tabs and map and chart rendering. The automated app check used the real database.
- The full local archive is `results/aws-20261115/aws-evidence.tar.gz`. Its SHA-256 is `1bc0ec8cd143ac385bc24af35a86deccda14cf1623f8d9876eef4873dd6e5412`. It includes two earlier warm-ups that failed during NFS output. We changed the mount settings and restarted the warm-ups before collecting the formal runs.
- The experiment used one month, one availability zone, and three repetitions per worker count. We did not monitor or control T2 CPU credits. OS, NFS, and database caches warmed naturally. Publishing each trial under a new dataset ID grew the database during the test.
- The control host was a single point of failure. We did not test recovery, cross-AZ communication, or concurrent user capacity.

The [handoff record](evidence/aws-20261115/handoff_status.json) describes the instance state when the experiment ended. If the control host is still available, `.\scripts\cloud_tunnel.ps1` forwards its dashboard to [port 18501](http://127.0.0.1:18501). Pass `-ControlAddress` if the instance's public address has changed.
