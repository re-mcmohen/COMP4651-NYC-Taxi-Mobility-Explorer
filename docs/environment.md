# Verified local environment

The three-EC2 Linux deployment was additionally validated on 2026-11-15; see [AWS results](AWS_EXPERIMENT_RESULTS.md). The version table below remains the original Windows local environment and must not be relabeled as the EC2 environment.

Validated on 2026-11-14, Windows 11 build 26300, x86-64, 24 logical CPUs and 33,752,997,888 bytes physical memory (about 31.4 GiB). These are host totals, not dedicated allocations. Local Spark uses two worker threads, four shuffle partitions, 2 GiB configured driver heap and at most two JDBC writer partitions.

| Component | Local version / location |
| --- | --- |
| Python | 3.13.5 (existing Anaconda interpreter, isolated project `.venv`) |
| Java | Eclipse Temurin 17.0.17+10, `.runtime/java` |
| PySpark | 4.0.1, bundled Hadoop client 3.4.1 |
| PostgreSQL | 17.7 portable EDB x86-64 binaries, `.runtime/pgsql` |
| PostGIS | 3.6.2 Windows bundle |
| PostgreSQL JDBC | 42.7.8 |
| Streamlit | 1.51.0 |
| PyArrow | 21.0.0 |
| Psycopg | 3.2.12 with binary driver |
| Pandas / Plotly / PyDeck | 2.3.3 / 6.4.0 / 0.9.1 |

Exact resolved local Python packages: `requirements-lock.txt`. Pinned direct dependencies: `requirements-app.txt` and `requirements-etl.txt`. Runtime URLs/checksums: bootstrap source and `.runtime/manifest.json`. Container base image manifests are pinned; image builds and EC2 execution remain unverified because Docker is absent from this machine.

Database connection uses localhost:55432, database/user `taxi`, and a randomly generated `.env` password; the app is localhost:8501. Server files, WAL and configuration are under `data/postgres`. No system PostgreSQL service was installed. The project ASCII drive alias is explained in [runbook](runbook.md), and points to the same physical project directory.

The native Windows helper provenance and Hadoop ABI combination are documented in [THIRD_PARTY](../THIRD_PARTY.md). Java/Spark filesystem startup, Parquet reads/writes, JDBC inserts, zone transformation, ST_DWithin and actual app rendering were exercised, rather than inferred from successful package installation.

Timing interpretations: `spark_start_seconds` measures session startup. `clean_aggregate_seconds` includes real input read/hash filtering, rejection accounting, materializing accepted rows and aggregate actions. Parquet write, JDBC insert and grouped reconciliation/publication are separate. `end_to_end_seconds` covers Spark startup through publication, excluding initial Python import/database schema/input checksum, post-publication ANALYZE, report output, JVM shutdown and any sample-preparation step. Throughput divides actual sampled input rows by clean/aggregate seconds. Database measurements use a single connection, include complete result fetching, avoid app cache and label natural database warming explicitly.
