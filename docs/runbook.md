# Windows runbook

Run the commands from the checkout. If the database and the full-month batch are already set up, start the services with:

```powershell
.\scripts\taxi.ps1 start
```

Open [the dashboard](http://127.0.0.1:8501). Choose dates and hours in the sidebar, then click **Apply filters**. The four tabs cover the map and time trends, zone comparison, nearby zones, and measured performance. Use **Refresh published data** to clear the dashboard cache.

## First run

Install Git and Python 3.13 before running the following commands. Bootstrap installs Java, PostgreSQL/PostGIS, and the Python dependencies inside the checkout.

```powershell
python scripts/bootstrap_windows.py
.\scripts\taxi.ps1 setup
.\scripts\taxi.ps1 etl -Dataset yellow-2024-01-dev -Fraction 0.033
.\scripts\taxi.ps1 test
.\scripts\taxi.ps1 etl
.\scripts\taxi.ps1 start
```

If PowerShell blocks the script, use a process-local execution policy, for example `powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\taxi.ps1 start`. Bootstrap creates a random local database password when `.env` is absent.

`setup` starts PostgreSQL, downloads and verifies the three TLC files, initializes the schema, and imports taxi zones. The default `etl` command processes the full month. Repeating a dataset ID replaces its published data in a transaction. Run only one ETL at a time for a given ID. If a run fails, check `.runtime/logs`. The previous successfully published version remains available.

## Tests and benchmarks

```powershell
.\scripts\taxi.ps1 test
.\scripts\taxi.ps1 benchmark
# Measure SQL on the published full-month dataset.
.\.venv\Scripts\python.exe -m benchmarks.run_queries --dataset yellow-2024-01-full --output results/full-query
.\.venv\Scripts\python.exe -m benchmarks.plot_results results/full-query
```

The benchmark prepares three deterministic, nested input samples of about 100,000, 500,000, and 1,000,000 rows. Sample preparation is timed separately from ETL. Each size runs in three fresh Spark processes. The SQL benchmark uses the largest sample. It covers three time windows, all zones and one fixed zone, and both detail and pre-aggregated queries. Each case gets three warm-ups and 20 timed runs per implementation. The runner checks that results match before timing.

A full run writes its configuration, dataset snapshot, timing CSVs, spatial checks, query plans, figures, and summaries under `results/<UTC timestamp>/`. The dashboard can display those figures. `--quick` runs each ETL size once.

## Service status

```powershell
.\scripts\taxi.ps1 status
.\scripts\taxi.ps1 stop
```

The native database listens on `127.0.0.1:55432`; the dashboard uses `127.0.0.1:8501`. Stop the native services before starting the local Compose stack, which uses the same ports.

## Local files

| Path | Contents |
| --- | --- |
| `data/raw/`, `data/manifest.json` | Original TLC inputs and checksums |
| `data/sample/`, `data/processed/` | Benchmark samples and ETL Parquet outputs |
| `data/postgres/`, `data/postgres-docker/` | Separate native Windows and Linux-container database files |
| `data/spark/` | Spark scratch files and warehouse |
| `.venv/`, `.runtime/`, `.cache/` | Python environment, portable tools, and caches |
| `.env` | Local settings and credentials |
| `results/`, `.runtime/logs/` | Benchmark outputs and runtime logs |

The launcher uses a free drive letter as a `SUBST` alias for the checkout when needed. This gives PostgreSQL and Spark a path without non-ASCII characters or spaces. If you remove the alias manually, stop the services first and use `subst` to check which drive points to the checkout.

For the team workflow, see [CONTRIBUTING.md](../CONTRIBUTING.md). The [shared Windows experiment snapshot](evidence/local-20261114/README.md) contains the timed runs and figures. Use the [EC2 deployment instructions](deployment_ec2.md) for Linux.
