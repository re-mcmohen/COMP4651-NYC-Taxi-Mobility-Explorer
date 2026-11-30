# Windows validation and benchmarks

These measurements were collected on 2026-11-14 on Windows 11 with Spark `local[2]`. See the [local environment](environment.md) for versions and timing definitions. The [EC2 results](AWS_EXPERIMENT_RESULTS.md) come from a separate deployment.

## Full-month run

January 2024 Yellow Taxi data contained **2,964,624** rows. The published batch, `yellow-2024-01-full`, held **2,870,059** accepted trips and **73,902** date/hour/zone aggregates. The 94,565 rejections comprised 870 invalid durations, 18 pickups outside the target month, 59,613 invalid distances, and 34,064 invalid fares. No rows were rejected for missing times.

The run wrote cleaned and aggregated Parquet, loaded staging tables over JDBC, and reconciled grouped counts and distance and fare sums before publishing. The zone lookup had 265 entries, with 263 valid map boundaries. PostGIS transformed the boundaries from EPSG:2263 to EPSG:4326. There were 2,859,730 mapped pickups and 10,329 unmapped pickups. Their sum matches the accepted trip count. Mean trip distance was 3.7331 miles and mean base fare was USD 18.4956. January had 23 weekdays and eight weekend days, all included in the respective daily denominators.

The successful full-month run took 40.59 s from Spark startup through publication. Its local record is `results/pipeline/73913603-765b-40cd-a679-9406ccaba0e2/run.json`. This was a single run.

## Tests and dashboard checks

`scripts/taxi.ps1 test` passed all nine tests in the recorded run. Coverage includes month boundaries, cross-month dropoffs, invalid fields, unknown zones, unchanged duplicate-looking rows, deterministic samples, weighted means, detail-versus-aggregate queries, geospatial units and inclusion, and reruns after failed staging validation. A Streamlit AppTest used the running database to check zone comparison and nearby searches.

We also checked all four tabs in a browser. The dashboard uses an inline blank basemap, so the taxi-zone layer can render without fetching map tiles. With the full month selected, a 2 km search at Times Square returned 24 complete zones and 1,694,063 pickups across those zones.

## Batch and SQL timings

The final run used three prepared nested samples and three new Spark processes per size.

| Input rows | Accepted trips | Median cleaning and aggregation |
| ---: | ---: | ---: |
| 97,866 | 94,876 | 3.754 s |
| 489,138 | 473,880 | 4.268 s |
| 978,281 | 947,427 | 4.962 s |

On the largest sample, the benchmark timed detail and pre-aggregated queries for three time windows across all zones and a fixed zone. Each case ran three warm-ups and 20 timed repetitions per implementation. All 240 timed results passed equivalence checks.

| All-zone query window | Detail p50 (ms) | Pre-aggregated p50 (ms) |
| --- | ---: | ---: |
| One hour | 0.772 | 0.361 |
| One day | 11.106 | 1.643 |
| Full sample date range | 696.995 | 49.724 |

The full-window latency ratio was 14.0× with a naturally warmed database. The dashboard was stopped for this run, while other workstation activity was uncontrolled. Pre-aggregation adds a table to write, store, and refresh. The spatial checks verify which zones a query returns. They do not measure GiST speedup.

The final run is `results/20261114T101820Z/`. The earlier `results/20261114T100626Z/` round was collected during dashboard development. The [shared snapshot](evidence/local-20261114/README.md) contains the final CSVs, configuration, provenance, and figures. The local directory additionally contains the query plans and per-run logs.
