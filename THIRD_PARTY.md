# Reused components and project contributions

We wrote the trip cleaning and rejection rules, deterministic sampling, pipeline orchestration, staging and publication checks, filtered SQL and spatial queries, dashboard, and benchmark scripts.

We used Apache Spark for batch processing, PostgreSQL/PostGIS for storage and spatial queries, and Streamlit for the dashboard. The project also depends on PyDeck, Plotly, PyArrow, pyshp, pyproj, Psycopg, and Matplotlib.

Public data: [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), January 2024 Yellow Taxi plus Taxi Zone lookup/boundaries. TLC does not guarantee provider data accuracy. The original data are not bundled with source.

Native Windows runtime downloads:

- [Eclipse Temurin 17.0.17+10](https://github.com/adoptium/temurin17-binaries/releases/tag/jdk-17.0.17%2B10), official JDK ZIP.
- [EDB PostgreSQL binaries](https://www.enterprisedb.com/download-postgresql-binaries), version 17.7.
- [OSGeo PostGIS Windows bundle](https://download.osgeo.org/postgis/windows/pg17/), 3.6.2 for PostgreSQL 17.
- [PostgreSQL JDBC](https://jdbc.postgresql.org/), version 42.7.8 from Maven Central.
- [cdarlint/winutils](https://github.com/cdarlint/winutils/tree/7386986d5d8a079b5cd4464f4599766dd27e7d13), Windows helper binaries from the Hadoop 3.3.6 directory, pinned by commit and SHA-256. These are community-built binaries, not an Apache binary release. They provide the Windows filesystem calls required by the Hadoop 3.4.1 runtime bundled with Spark 4.0.1; this combination was tested locally. Linux containers do not download or use these helpers.

Every runtime artifact's source URL and digest is recorded in `.runtime/manifest.json` and pinned in bootstrap. Direct Python dependencies are pinned in requirements files; `requirements-lock.txt` captures the actual local Python 3.13 resolved environment. Docker base images are pinned by manifest digest. See the [EC2 results](docs/AWS_EXPERIMENT_RESULTS.md#environment) for the container runtime used in the three-host test. Retain upstream license/notice files with redistributed dependencies; no downloaded binaries are committed to this repository.
