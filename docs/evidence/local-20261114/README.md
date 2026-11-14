# Local measurement snapshot — 2026-11-14

This is a small team-shareable copy of the actual `results/20261114T101820Z/` run. Full raw data, database files, portable dependencies, per-run ETL logs and other runtime artifacts remain in the local project directory and are not committed.

- `etl_runs.csv`: three fresh Spark processes at each of three prepared input sizes (nine measurements).
- `query_runs.csv`: detail/aggregate pairs at three time scopes × all/fixed zones × 20 repetitions × two implementations (240 measurements), with correctness and complete result-fetch time.
- `config.json`: actual version, resource, source hash, cache and measurement configuration.
- `dataset.json`: measured sample, source checksums and published batch provenance; source/output paths are displayed relative to the project for portability.
- `data_manifest.json`, `sample_manifests/`: original public inputs and deterministic nested sample provenance.
- `spatial_checks.json`: actual zone IDs for two places × three radii.
- `summary.md` and `figures/`: numeric query summary and readable measured result charts.
- `provenance.json`: hashes of copied original result files and notes about path normalization. CSV measurements and figure bytes are copied unchanged.

Input sizes: 97,866 / 489,138 / 978,281 rows, with 94,876 / 473,880 / 947,427 accepted trips. Spark runs in `local[2]` mode. The dashboard was stopped during the final run; background OS activity on the shared workstation was uncontrolled. SQL measurements are warm-cache and bypass the application cache. They are not EC2, distributed scaling or cold-cache measurements.

![Spark batch measurements](figures/etl_scaling.png)

![Query latency comparison](figures/query_latency.png)

Cleaning/aggregation timings include input I/O and quality checks; preparation, JVM startup, output writes and publication are separated in the CSV. The maximum-sample whole-window query measured about 697.0 ms detail vs 49.7 ms pre-aggregate p50; do not generalize this ratio to other inputs or deployments. Small-sample p95 is descriptive. Pre-aggregation also incurs storage/write/refresh costs.

Source hashes in the original measurement config describe that execution, before later documentation and figure-style changes. The current source and figure generator are versioned by Git; this snapshot is historical evidence, not a fresh measurement of every subsequent commit.
