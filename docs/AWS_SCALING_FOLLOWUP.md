# EC2 scaling, input layout, and JDBC writes

On 2026-11-19 we ran 36 measured trials on four EC2 instances. On the original monthly workload, moving from two to three workers saved 1.30 s in Spark cleaning and aggregation, while the median full pipeline went from 62.62 s to 63.43 s. Rewriting the input and allowing more concurrent JDBC writes lowered the full-pipeline time by 6.9% with two workers and 10.8% with three, each against its own original configuration.

[Per-run records](evidence/aws-scaling-20261119/README.md) · [Summary statistics](evidence/aws-scaling-20261119/summary.json)

![EC2 scaling results with min–max ranges](evidence/aws-scaling-20261119/scaling.png)

## One month, full pipeline

Each entry is a median of three runs. Parentheses give the full-pipeline min–max. All times are in seconds.

| Workers | Input and JDBC write limit | Peak active scan tasks | Clean and aggregate | JDBC write | Full pipeline |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Original file, 2 | 2 | 18.34 | 15.60 | 69.56 (68.04–69.91) |
| 1 | 24 Snappy files, 2 | 2 | 17.01 | 12.36 | 64.66 (61.98–67.02) |
| 2 | Original file, 2 | 3 | 15.73 | 13.83 | 62.62 (62.17–65.41) |
| 2 | 24 Snappy files, 2 | 4 | 15.00 | 11.49 | 59.37 (59.00–61.45) |
| 2 | 24 Snappy files, 4 | 4 | 15.29 | 9.58 | **58.28 (57.88–59.57)** |
| 3 | Original file, 2 | 3 | 14.43 | 16.73 | 63.43 (62.65–63.90) |
| 3 | 24 Snappy files, 2 | 6 | 14.38 | 12.06 | 60.06 (58.18–62.20) |
| 3 | 24 Snappy files, 6 | 6 | 14.03 | 9.63 | **56.56 (56.36–56.97)** |

The original file generated three scan tasks that read rows. With two or three workers, only three slots could scan at once. Rewriting the file raised peak scan concurrency to four and six, respectively. With three workers and two JDBC writers, however, cleaning and aggregation changed from 14.43 s to 14.38 s and the observed ranges overlapped.

On the rewritten input, raising JDBC's write limit reduced write time from 11.49 s to 9.58 s with two workers and from 12.06 s to 9.63 s with three. Full-pipeline time fell by 1.09 s and 3.50 s, respectively. The fastest two- and three-worker setups processed about 50,900 and 52,400 input rows/s over the full pipeline. PostgreSQL reconciliation and publication still took about 20 s.

Writing and reading back the shards took a median of 2.29 s. Complete preparation, including the source checksum, copying, and replay links, took 2.48 s. The 24 shards took up 62.71 MB, compared with 49.96 MB for the original. Preparation is outside the table timings. A workflow that rewrites every input batch has to pay that cost each time.

## Four copies of the month, Spark only

These trials used 11,858,496 logical input rows and timed only cleaning and aggregation.

| Input | Two workers | Three workers | 2→3 speedup | Input throughput, two → three |
| --- | ---: | ---: | ---: | ---: |
| Original ZSTD | 24.67 s (23.64–24.83) | 20.75 s (20.71–21.08) | **1.19×** | 481,000 → 571,000 rows/s |
| Sharded Snappy | 27.38 s (27.29–27.62) | 20.33 s (20.01–21.96) | **1.35×** | 433,000 → 583,000 rows/s |

With the original format, adding a third worker raised peak scan concurrency from four to six and reduced the median by 15.9%. The sharded layout had a larger relative speedup partly because it took 11.0% longer than the original format on two workers. On three workers, the two input formats had overlapping timing ranges.

## How we ran the trials

The four hosts were `t2.medium` instances (2 vCPU, 4 GiB RAM, 30 GiB disks) in `us-east-1d) running Ubuntu 24.04.5 LTS. The control host ran the Spark 4.0.1 master and driver, PostGIS, and NFS. All three workers stayed registered. Each participating worker ran a two-core, 1 GiB executor, and applications were capped at two, four, or six total cores. Spark event logs confirmed the expected number of task hosts in all 36 trials. We measured the [earlier one- and two-worker experiment](AWS_EXPERIMENT_RESULTS.md) on another day and reran the baseline for this comparison.

The monthly input contains 2,964,624 rows, of which 2,870,059 passed cleaning and produced 73,902 hourly zone groups. The original ZSTD Parquet has three row groups. The rewrite kept the rows in source order, including duplicates, and used 24 Snappy files. The preparation script read back and compared every field. Since both file layout and compression changed, their timing effect is measured together. Peak scan concurrency counts tasks that read rows and overlap for at least 100 ms.

For the replay, four logical copies increased scan and cleaning work while keeping the same hourly zone keys. The copies used hard links and could share the host page cache. The Spark-only timer includes the input read and ends after statistics are materialized, excluding Spark startup, output writes, and database work.

The full-pipeline timer starts before staging-table preparation and ends after validation and publication. Each run used a fresh JVM. Each configuration had three timed runs, with order varied across rounds, plus a three-worker full-pipeline warm-up. OS, NFS, and PostgreSQL caches warmed naturally. Published datasets accumulated during testing. The two-worker trials could use any two of the three identical workers. T2 CPU credits were not recorded.

All 24 full-pipeline trials passed staging checks. We also compared all 73,902 published hourly zone groups against the same-day two-worker original-format baseline and reconciled counts, distance, and fare sums. All 12 replay trials matched on classification counts, valid records, aggregate groups, and totals. [PostgreSQL checks](evidence/aws-scaling-20261119/published_checks.json)

## Reproduce the experiment

Use the [EC2 deployment guide](deployment_ec2.md) to set up one control host and three workers. Export shared storage to the workers' private IPs with `root_squash`. Use the same named non-root UID/GID for driver and worker containers, and grant that identity write access to the shared data and benchmark directories. Mount the same NFS share at `/project/data/shared` in every container.

Run from the checkout on the control host. Define the `dc` shell function from the [AWS Academy guide](AWS_ACADEMY_EXPERIMENT_GUIDE.md#install-docker-and-configure-each-host).

```bash
dc run --rm etl python -m benchmarks.run_scaling prepare data/raw/yellow_tripdata_2024-01.parquet
dc run --rm etl python -m benchmarks.run_scaling trial 3 split-jdbc --warmup
for pass in 1 2 3; do
  dc run --rm etl python -m benchmarks.run_scaling suite --round "$pass"
  dc run --rm etl python -m benchmarks.run_scaling suite --replay --round "$pass"
done
dc run --rm etl python -m benchmarks.summarize_scaling results/scaling --check-postgres
```

Use a fresh shared experiment directory for input preparation. On restart, the suite skips verified CSV entries that match the workload, worker count, setup, and repeat number. The regular pipeline can also take the sharded input directory and the desired `JDBC_PARTITIONS` setting.
