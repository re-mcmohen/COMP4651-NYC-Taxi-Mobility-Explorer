CREATE EXTENSION IF NOT EXISTS postgis;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE TABLE IF NOT EXISTS taxi_zones (
    location_id integer PRIMARY KEY,
    zone text NOT NULL,
    borough text NOT NULL,
    service_zone text,
    geom geometry(MultiPolygon,4326),
    geog geography(MultiPolygon,4326) GENERATED ALWAYS AS (geom::geography) STORED,
    CHECK (geom IS NULL OR (ST_IsValid(geom) AND NOT ST_IsEmpty(geom)))
);
CREATE INDEX IF NOT EXISTS taxi_zones_geog_idx ON taxi_zones USING gist(geog);
CREATE TABLE IF NOT EXISTS datasets (
    dataset_id text PRIMARY KEY,
    run_id uuid NOT NULL,
    published_at timestamptz NOT NULL DEFAULT now(),
    config jsonb NOT NULL,
    quality jsonb NOT NULL,
    clean_count bigint NOT NULL CHECK (clean_count >= 0),
    date_start date NOT NULL,
    date_end date NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id uuid PRIMARY KEY,
    dataset_id text NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    status text NOT NULL CHECK(status IN ('running','success','failed')),
    config jsonb NOT NULL,
    quality jsonb,
    timings jsonb,
    error text
);
CREATE TABLE IF NOT EXISTS trip_core (
    dataset_id text NOT NULL,
    pickup_at timestamp NOT NULL,
    dropoff_at timestamp NOT NULL,
    pickup_date date NOT NULL,
    pickup_hour integer NOT NULL CHECK (pickup_hour BETWEEN 0 AND 23),
    pickup_zone_id integer NOT NULL,
    dropoff_zone_id integer NOT NULL,
    trip_distance double precision NOT NULL CHECK (trip_distance > 0 AND trip_distance < 'Infinity'::float8),
    fare_amount double precision NOT NULL CHECK (fare_amount >= 0 AND fare_amount < 'Infinity'::float8)
);
CREATE INDEX IF NOT EXISTS trip_core_filter_idx ON trip_core(dataset_id,pickup_date,pickup_hour,pickup_zone_id);
CREATE TABLE IF NOT EXISTS zone_hourly_stats (
    dataset_id text NOT NULL,
    pickup_date date NOT NULL,
    pickup_hour integer NOT NULL CHECK(pickup_hour BETWEEN 0 AND 23),
    pickup_zone_id integer NOT NULL,
    trip_count bigint NOT NULL CHECK(trip_count>0),
    distance_sum double precision NOT NULL,
    fare_sum double precision NOT NULL,
    PRIMARY KEY(dataset_id,pickup_date,pickup_hour,pickup_zone_id)
);
-- Zone IDs intentionally have no FK: unknown/unmapped trips must survive.
