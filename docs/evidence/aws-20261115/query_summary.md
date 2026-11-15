Warm database measurements; no Streamlit cache. Counts and sums reconciled before timing. SQL latency measures database query optimization; Spark worker scaling is evaluated separately.

   scope      zones implementation      p50_ms      p95_ms  repeats
     all  all_zones      aggregate   74.655382   76.346283       20
     all  all_zones         detail 1970.211158 2041.284864       20
     all fixed_zone      aggregate   12.369727   13.094823       20
     all fixed_zone         detail  231.920236  237.453518       20
     day  all_zones      aggregate    2.990680    3.535971       20
     day  all_zones         detail   48.619082   49.425560       20
     day fixed_zone      aggregate    0.421171    0.815186       20
     day fixed_zone         detail    2.051659    3.105540       20
day_hour  all_zones      aggregate    0.654997    1.075045       20
day_hour  all_zones         detail    2.094991    2.724148       20
day_hour fixed_zone      aggregate    0.267954    0.703598       20
day_hour fixed_zone         detail    0.433816    0.820009       20
