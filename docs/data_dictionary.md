# Data dictionary and semantics

Source: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Downloads are immutable project inputs, pinned to SHA-256 in `scripts/download_data.py`; actual URLs, sizes, original schema and checksums are in `data/manifest.json`. TLC data are provider submissions and may be inaccurate. No causal or unmet-demand interpretation is claimed.

| Original | Clean / derived | Meaning |
| --- | --- | --- |
| tpep_pickup_datetime | pickup_at, pickup_date, pickup_hour | New York wall-clock timestamp without timezone, local date, integer hour 0–23 |
| tpep_dropoff_datetime | dropoff_at | Must be later than pickup; dropoff may cross the month boundary |
| PULocationID | pickup_zone_id | Original ID, missing/unparseable → -1, unmapped IDs retained |
| DOLocationID | dropoff_zone_id | Original ID, missing/unparseable → -1 |
| trip_distance | trip_distance / distance_sum | Finite positive miles; no upper cutoff |
| fare_amount | fare_amount / fare_sum | Finite nonnegative USD base fare; zero allowed; excludes tips, taxes and other total-payment components |

Spark reads timestamps as TIMESTAMP_NTZ and PostgreSQL stores `timestamp without time zone`. The session timezone is America/New_York. January 2024 has no daylight-saving transition. Extension to DST transition months requires an explicit ambiguity policy before interpretation as elapsed instants.

Cleaning assigns exactly one reason per row, in order: missing/unparseable pickup or dropoff; nonpositive duration; pickup outside `[2024-01-01,2024-02-01)`; invalid distance; invalid fare; accepted. The report records each observed reason; absent reasons imply zero. Input = accepted + rejected. Identical-valued trips are not deduplicated. Missing/unmapped zones are not a rejection reason.

`zone_hourly_stats` grain is `(dataset_id,pickup_date,pickup_hour,pickup_zone_id)` with count and numeric sums. Means are `SUM(sum)/SUM(count)`. Empty means are absent, displayed as an em dash. Calendar day denominators include dates without trips; holidays are classified by their day of week.

The official lookup has 265 labels. The boundary file has 263 mapped zones in EPSG:2263 (US survey feet); import reads `.prj` with pyproj, transforms with PostGIS to EPSG:4326, unions geometry by LocationID and validates polygons. IDs with no geometry remain in the lookup and trip totals. Negative or otherwise unrecognized IDs also remain in totals. Map totals + unmapped = overall totals.

`ST_DWithin(geog,point_geography,radius_m)` measures distance to whole zone polygons in meters, backed by a matching GiST geography index. Radius zero includes intersecting polygons. Whole-zone trip counts are reported; precise pickup coordinates and exact in-radius trip counts are unavailable.
