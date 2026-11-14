"""Spark SQL transforms only: compatible with remote JVM workers (no Python UDFs)."""
from datetime import date
from pyspark.sql import functions as F


def month_bounds(month):
    start = date.fromisoformat(month + "-01")
    end = date(start.year + (start.month == 12), start.month % 12 + 1, 1)
    return start, end


def sample_trips(df, config, fraction):
    if not 0 < fraction <= 1:
        raise ValueError("fraction must be in (0,1]")
    missing = set(config["required_columns"]) - set(df.columns)
    if missing:
        raise ValueError(f"Missing required input columns: {sorted(missing)}")
    # Hash original values before cleaning; equal records retain multiplicity.
    bucket = F.pmod(F.xxhash64(*[F.col(c) for c in config["required_columns"]], F.lit(config["sample_seed"])),
                    F.lit(config["sample_modulus"]))
    return df.where(bucket < int(fraction * config["sample_modulus"]))


def classify_trips(df, month):
    start, end = month_bounds(month)
    df = df.selectExpr("try_cast(tpep_pickup_datetime as timestamp_ntz) pickup_at",
                       "try_cast(tpep_dropoff_datetime as timestamp_ntz) dropoff_at",
                       "coalesce(try_cast(PULocationID as int),-1) pickup_zone_id",
                       "coalesce(try_cast(DOLocationID as int),-1) dropoff_zone_id",
                       "try_cast(trip_distance as double) trip_distance",
                       "try_cast(fare_amount as double) fare_amount")
    distance, fare = F.col("trip_distance"), F.col("fare_amount")
    reason = (F.when(F.col("pickup_at").isNull() | F.col("dropoff_at").isNull(), "missing_time")
        .when(F.col("dropoff_at") <= F.col("pickup_at"), "invalid_duration")
        .when((F.col("pickup_at") < F.lit(str(start))) | (F.col("pickup_at") >= F.lit(str(end))), "outside_month")
        .when(distance.isNull() | F.isnan(distance) | (distance <= 0) | (distance == float("inf")), "invalid_distance")
        .when(fare.isNull() | F.isnan(fare) | (fare < 0) | (fare == float("inf")), "invalid_fare")
        .otherwise("accepted"))
    return df.withColumn("reason", reason)


def accepted_trips(classified, dataset_id):
    return (classified.where("reason='accepted'").drop("reason")
            .withColumn("pickup_date", F.to_date("pickup_at"))
            .withColumn("pickup_hour", F.hour("pickup_at"))
            .withColumn("dataset_id", F.lit(dataset_id)))
