Warm database measurements; no Streamlit cache. Counts and sums reconciled before timing. Nested hash samples are materialized before ETL timing; each scale reads its own files. Clean + aggregate includes input I/O and quality checks; startup, Parquet output, JDBC write and publish are recorded separately. Single-machine local mode is not a cluster scaling result.

   scope      zones implementation    p50_ms     p95_ms  repeats
     all  all_zones      aggregate  49.72425  50.746190       20
     all  all_zones         detail 696.99535 714.622945       20
     all fixed_zone      aggregate  10.67285  11.181720       20
     all fixed_zone         detail 133.28610 143.600305       20
     day  all_zones      aggregate   1.64280   1.762070       20
     day  all_zones         detail  11.10600  11.925800       20
     day fixed_zone      aggregate   0.28550   0.374270       20
     day fixed_zone         detail   0.70770   0.913530       20
day_hour  all_zones      aggregate   0.36065   0.433550       20
day_hour  all_zones         detail   0.77160   0.974215       20
day_hour fixed_zone      aggregate   0.21350   0.324630       20
day_hour fixed_zone         detail   0.28395   0.382810       20
