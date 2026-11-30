# NYC Taxi Mobility Explorer

English | [简体中文](README.zh-CN.md)

COMP4651 group project · Wide Project (W2)

Explore where and when New York City's yellow taxi trips started in January 2024. The dashboard shows hourly pickup counts, compares two taxi zones, and finds zones near a selected location. Completed trips describe observed travel. The data cannot tell us how many people tried to get a taxi and could not.

## Run it

On Windows, install Git and Python 3.13, then run these commands from the checkout:

```powershell
python scripts/bootstrap_windows.py
.\scripts\taxi.ps1 setup
.\scripts\taxi.ps1 etl
.\scripts\taxi.ps1 start
```

Open [the dashboard](http://127.0.0.1:8501). If the full-month batch is already published, run only the last command. The [Windows runbook](docs/runbook.md) covers a small test batch, automated tests, and benchmarking. For Linux, see [Compose deployment](docs/deployment_ec2.md). For the tested multi-host configuration, see the [AWS Academy guide](docs/AWS_ACADEMY_EXPERIMENT_GUIDE.md).

## How it works

| Component | Role |
| --- | --- |
| PySpark | Reads the TLC trip Parquet, checks trip fields, and groups valid pickups by New York date, hour, and taxi zone. |
| PostgreSQL and PostGIS | Store trip details and hourly aggregates, answer filtered SQL queries, and find zone polygons within a radius. |
| Streamlit | Displays the map, time trends, two-zone comparison, nearby zones, and measured performance. Dashboard filters query PostgreSQL. |
| Docker Compose | Packages the services for Linux and EC2. |

The full-month input contains 2,964,624 records. Cleaning retained 2,870,059 trips and produced 73,902 hourly zone groups. The map uses taxi zone boundaries from the [NYC TLC data page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). A nearby search reports totals for the matching **whole zones** because the TLC trip records give zone IDs rather than pickup coordinates.

See the [architecture](docs/architecture.md) and [data dictionary](docs/data_dictionary.md) for the publication workflow, cleaning rules, and metric definitions. [Project contributions and reused components](THIRD_PARTY.md) lists the group's work, upstream software, and data sources.

## Experiments

| Setup | Measured result | Details |
| --- | --- | --- |
| Windows, Spark `local[2]` | Across samples of 97,866 to 978,281 input rows, median cleaning and aggregation time rose from 3.754 s to 4.962 s. | [Local validation](docs/validation.md) |
| EC2, one and two Spark workers | The second worker reduced median cleaning and aggregation time from 19.620 s to 16.641 s. On the same EC2 database, hourly pre-aggregation reduced whole-month, all-zone query p50 from 1,970.211 ms to 74.655 ms. | [Cluster and query results](docs/AWS_EXPERIMENT_RESULTS.md) |
| EC2, up to three Spark workers | For three workers on the monthly workload, changing the Parquet layout and raising JDBC write parallelism reduced median time to publication from 63.43 s to 56.56 s. | [Input layout and JDBC results](docs/AWS_SCALING_FOLLOWUP.md) |
| EC2, Spark configuration | On two workers with four copies of the month, a 16 MiB scan partition limit reduced median cleaning and aggregation time from 15.96 s to 11.57 s. | [Spark tuning results](docs/SPARK_TUNING_RESULTS.md) |

The linked pages give the workload definitions, timing boundaries, correctness checks, and limits for each comparison. The checked-in CSVs, figures, and run metadata are under [docs/evidence](docs/evidence/).

## Repository layout

| Path | Contents |
| --- | --- |
| `etl/`, `scripts/` | Trip cleaning and aggregation, pipeline launcher, data download, and zone import |
| `db/init/`, `taxi/` | PostGIS schema and indexes, database connections, and query functions |
| `app/Home.py` | Streamlit dashboard |
| `benchmarks/`, `config/`, `tests/` | Experiment runners, settings, and test suite |
| `deploy/aws/` | Multi-host EC2 Compose configuration |

See [CONTRIBUTING.md](CONTRIBUTING.md) for the team workflow and the [course guidelines](docs/reference/Project_Guidelines_2026-1.pdf) for submission requirements.
