# Implementation design

```mermaid
flowchart LR
  Raw[Official Parquet + zone files] --> Spark[Spark SQL cleaning and aggregation]
  Raw --> Zones[PostGIS CRS transform and geometry validation]
  Spark --> Files[Versioned Parquet outputs]
  Spark --> Stage[JDBC per-run staging tables]
  Stage --> Checks[Count and grouped-sum reconciliation]
  Checks --> Publish[Atomic dataset replacement]
  Publish --> DB[(PostGIS detail + hourly statistics)]
  Zones --> DB
  DB --> UI[Streamlit: map / time / comparison / radius]
  DB --> Bench[Paired query experiments]
  Spark --> Bench
  Bench --> Results[CSV / plans / figures / configuration]
```

The batch pipeline uses Spark DataFrame / SQL expressions without Python UDFs, and never collects all trip records on the driver. Only the small rejection summary and metadata are collected. Raw samples retain duplicates, and use a seeded, original-field xxhash64 modulo threshold so smaller samples are nested in larger samples. The benchmark materializes samples before timing to avoid reading the full original source at every scale.

Each pipeline run owns unique staging tables, versioned Parquet paths and a pipeline_runs record. A PostgreSQL session advisory lock excludes concurrent publishers of the same dataset. Spark JDBC writes use bounded partitions, transactions and batch inserts. Speculative execution is disabled and task failure retries are limited; on any failed write the run aborts and never publishes its staging data.

Publication independently checks the staging detail count, aggregate total, and every date/hour/zone's count and sums with recorded floating tolerance. One database transaction replaces detail and aggregate rows, publishes dataset metadata and marks the run successful. Earlier snapshots remain readable through PostgreSQL MVCC. The dashboard uses a repeatable-read transaction for the complete numerical snapshot, weighted averages, map accounting and calendar denominators. Cache keys include dataset revision and every filter.

The published database state is atomic. The Parquet filesystem is not transactionally coupled to PostgreSQL: failed runs may leave versioned unpublished Parquet, which the app never reads. A process killed without executing `finally` can leave staging tables and a running audit record; publication is still safe, but operator cleanup may be needed. Historical run outputs are retained deliberately. Automatic retention, resumable jobs, high availability and incremental ingestion are outside this implementation.

Configuration separates Spark master, driver address/ports, executor resources, input/output URIs, database host and JDBC concurrency from business logic. Single-host Compose shares the same project path among workers. Multi-host deployment must supply genuinely shared input/output storage and reachable driver/database addresses; pointing to a driver's private local file does not distribute it to other hosts.
