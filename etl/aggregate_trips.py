from pyspark.sql import functions as F


def aggregate_trips(clean):
    return clean.groupBy("dataset_id", "pickup_date", "pickup_hour", "pickup_zone_id").agg(
        F.count("*").alias("trip_count"), F.sum("trip_distance").alias("distance_sum"),
        F.sum("fare_amount").alias("fare_sum"))
