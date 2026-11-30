# Spark partitioning, AQE, and executor layout

On 2026-11-19 we measured 210 Spark cleaning and aggregation runs and 18 full-pipeline runs on four EC2 instances. For the four-copy workload on two workers, a 16 MiB scan partition limit cut Spark time by 27.5%. On one month, disabling adaptive query execution (AQE) saved 4–6% in Spark, while the end-to-end medians moved by only 0.2–0.4 s.

[Raw timings, configuration checks, and figures](evidence/aws-spark-tuning-20261119/README.md)

## Full-pipeline reruns on one month

Each setup ran three times in fresh Spark applications. Entries are medians. Parentheses give the end-to-end min–max, in seconds.

| Workers | Spark configuration | Clean and aggregate | JDBC | Reconcile and publish | End to end |
| ---: | --- | ---: | ---: | ---: | ---: |
| 2 | Baseline | 15.39 s | 9.54 s | 15.62 s | 53.21 s (52.76–53.69) |
| 2 | AQE disabled | **14.47 s** | 9.59 s | 15.44 s | **52.82 s (52.15–54.09)** |
| 2 | 4 shuffle partitions | 15.46 s | 9.48 s | 16.39 s | 53.85 s (53.55–54.55) |
| 3 | Baseline | 14.08 s | 9.48 s | 15.34 s | **51.54 s (50.54–52.31)** |
| 3 | AQE disabled | **13.46 s** | 9.56 s | 16.22 s | 51.73 s (50.46–52.19) |
| 3 | AQE coalescing target of 4 MiB | 14.22 s | 9.62 s | 16.59 s | 52.36 s (51.88–52.87) |

With AQE off, Spark time fell 6.0% on two workers and 4.3% on three. End-to-end time fell 0.7% on two workers and rose 0.4% on three, with overlapping ranges in both cases. JDBC writes and database publication took about 25–26 s combined, roughly half the full run.

![Full-pipeline candidate timings](evidence/aws-spark-tuning-20261119/spark-pipeline.png)

## Spark SQL screening

The 128 MiB default scan limit worked well for one month. With four copies of the month, setting 16 MiB cut two-worker cleaning and aggregation from **15.96 s to 11.57 s** and raised throughput from about 740,000 to 1.03 million input rows/s. The same setting raised the three-worker median from 7.94 s to 8.22 s.

![Median timings for 16 Spark SQL configurations across workloads and worker counts](evidence/aws-spark-tuning-20261119/spark-parameters.png)

| Four-copy scan limit | Scan tasks, two / three workers | Two-worker median | Three-worker median |
| --- | ---: | ---: | ---: |
| 128 MiB (baseline) | 5 / 6 | 15.96 s | 7.94 s |
| 32 MiB | 20 / 20 | 11.99 s | 8.64 s |
| 16 MiB | 33 / 33 | **11.57 s** | 8.22 s |
| 8 MiB | 96 / 96 | 12.73 s | 9.18 s |
| 4 MiB | 96 / 96 | 13.08 s | 8.56 s |

On two workers, the five baseline scan tasks had four concurrent slots. At 16 MiB, scan and classification time fell from 6.95 s to 5.15 s and materializing the cleaned-data cache fell from 7.40 s to 5.22 s. Aggregation time changed little. On three workers, the six baseline scan tasks could run concurrently. On two workers, going from 33 to 96 scan tasks raised the count of successful tasks across the application from 194 to 509, including the verification actions.

Initial shuffle settings of 2, 4, 8, 12, 24, and 48 corresponded to 3, 5, 9, 13, 25, and 49 tasks reading shuffle in the aggregation phase, including the final count. For the one-month workload on two workers, moving from 8 to 48 shuffle partitions increased the median from 3.28 s to 3.70 s. The default AQE setup still had nine shuffle-reading tasks. Turning AQE off reduced the median number of successful tasks from 49 to 40 on two workers and from 59 to 46 on three. The screening medians went from 3.28 s to 3.22 s and from 2.62 s to 2.39 s, respectively, with overlapping timing ranges.

## Executor heap and layout

| Workers | Executors per worker | One-month Spark time | Four-copy Spark time |
| ---: | --- | ---: | ---: |
| 2 | One, 2 cores / 1 GiB | 3.28 s | 15.96 s |
| 2 | One, 2 cores / 2 GiB | 4.09 s | 16.61 s |
| 3 | One, 2 cores / 1 GiB | 2.62 s | 7.94 s |
| 3 | One, 2 cores / 2 GiB | 3.27 s | 9.04 s |
| 3 | Two, 1 core / 1 GiB each | 4.20 s | 10.28 s |

Increasing the heap did not shorten the Spark stage in these runs. On three workers with the same total cores and heap, two smaller executors per worker took longer than one larger executor per worker. Both layouts peaked at six active scan tasks. The baseline logged zero disk spill. We obtained the 1 GiB baseline during the earlier SQL screening and interleaved the 2 GiB layouts later, so JVM run time and EC2 load could differ.

## Experimental setup

Spark Standalone 4.0.1 ran on four `t2.medium` instances in one availability zone. Two active workers supplied four executor cores and three supplied six. We verified task hosts and executor layouts in Spark event logs. The control host ran the master, driver, NFS, and PostGIS. The preceding [input layout and JDBC experiment](AWS_SCALING_FOLLOWUP.md) used a separate set of runs.

| Factor | Baseline | Other settings |
| --- | --- | --- |
| `spark.sql.files.maxPartitionBytes` | 128 MiB | 4, 8, 16, and 32 MiB |
| `spark.sql.shuffle.partitions` | 8 | 2, 4, 6, 12, 24, and 48 |
| AQE | Enabled, default coalescing | AQE disabled, coalescing disabled, or a 4 MiB coalescing target with parallelism-first disabled |
| Combined settings | Default scan and shuffle | 8 MiB with 12 shuffle partitions, or 16 MiB with AQE coalescing disabled |
| Executor heap | One 2-core / 1 GiB executor per worker | One 2-core / 2 GiB executor per worker |
| Executor layout on three workers | One 2-core / 2 GiB executor per worker | Two 1-core / 1 GiB executors per worker |

We fixed `spark.sql.files.openCostInBytes` at 4 MiB. Scan task counts come from event logs. The shuffle setting gives the initial partition count, while reported shuffle-reading tasks include the output-count action. Peak scan concurrency counts tasks that read rows and overlap by at least 100 ms. [Spark 4.0.1 tuning documentation](https://spark.apache.org/docs/4.0.1/sql-performance-tuning.html)

**Screening.** We tested 16 SQL settings with each worker count, using 2,964,624 monthly rows and a replay with four logical copies. Both used the 24 validated Snappy shards. The replay kept duplicate rows and the same hourly zone keys. Each Spark application warmed up both workloads, then interleaved settings in seeded random order. Each setting, size, and worker count had three timed repetitions with the Spark DataFrame cache cleared between runs. The timer starts at input read and covers classification, cleaned-cache materialization, and aggregate materialization. It excludes JVM startup and the output validation queries.

**Full-pipeline reruns.** For each worker count we selected two candidates by single-month screening median and reran them alongside their baseline. Each run used a fresh Spark application and covered Parquet output, JDBC writes, reconciliation, and publication. JDBC remained fixed at four writers on two workers and six on three. The dedicated test database was reset to its initial table state before each run, outside the timer.

**Checks and limits.** Screened runs verified input and accepted counts, all rejection counts, aggregate group counts, distance and fare sums, and the executor layout. Full-pipeline runs used staging reconciliation and transactional publication. Figures show medians and observed min–max ranges. OS and NFS caches warmed naturally on burstable EC2 instances.

## Reproduce the experiment

Follow the [deployment and input preparation steps](AWS_SCALING_FOLLOWUP.md#reproduce-the-experiment) for one control host and three workers. Use test instances and a test PostGIS service. The runner creates a dedicated `taxi_spark_tuning` database and resets its experiment tables before subsequent trials.

```bash
trial() {
  dc run --rm etl python -m benchmarks.run_spark_tuning screen "$@"
}
trial 2 1 --pilot
trial 2 1
trial 3 1
trial 3 2
trial 2 2
trial 2 3
trial 3 3
for repeat in 1 2 3; do
  trial 2 "$repeat" --layout 2c-2g
  trial 3 "$repeat" --layout 2c-2g
  trial 3 "$repeat" --layout 1c-1g
done
dc run --rm etl python -m benchmarks.run_spark_tuning end-to-end
dc run --rm etl python -m benchmarks.summarize_spark_tuning results/spark-tuning \
  --events /project/data/shared/events-spark-tuning
```

The shared `events-spark-tuning/` directory stores the original Spark events. Per-run CSVs and full-pipeline reports are in `results/spark-tuning/`. The runner skips completed configurations and repeat numbers on restart.
