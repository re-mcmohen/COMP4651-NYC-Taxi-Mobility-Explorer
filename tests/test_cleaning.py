import pytest
from taxi.settings import project_config
from etl.clean_trips import classify_trips,accepted_trips,sample_trips,month_bounds
from etl.aggregate_trips import aggregate_trips


def source(spark):
    return spark.sql("""SELECT * FROM VALUES
      ('2024-01-01 00:00:00','2024-01-01 00:10:00',161,237,1.0,10.0),
      ('2024-01-01 00:00:00','2024-01-01 00:10:00',161,237,1.0,10.0),
      ('2024-01-31 23:59:59','2024-02-01 00:10:00',999,null,9.0,30.0),
      (null,'2024-01-01 01:00:00',1,1,1.0,5.0),
      ('2024-01-01 01:00:00','2024-01-01 01:00:00',1,1,0.0,-1.0),
      ('2024-02-01 00:00:00','2024-02-01 00:10:00',1,1,1.0,5.0),
      ('2023-12-31 23:59:59','2024-01-01 00:10:00',1,1,1.0,5.0),
      ('2024-01-01 02:00:00','2024-01-01 02:10:00',1,1,cast('NaN' as double),5.0),
      ('2024-01-01 02:00:00','2024-01-01 02:10:00',1,1,1.0,cast('Infinity' as double)),
      ('2024-01-01 02:00:00','2024-01-01 02:10:00',1,1,1.0,-1.0),
      ('2024-01-01 02:00:00','2024-01-01 02:10:00',1,1,cast('Infinity' as double),5.0),
      ('2024-01-01 02:00:00','2024-01-01 02:10:00',1,1,1.0,0.0)
      AS t(tpep_pickup_datetime,tpep_dropoff_datetime,PULocationID,DOLocationID,trip_distance,fare_amount)""")


def test_cleaning_accounting_and_boundaries(spark):
    df = source(spark)
    classified = classify_trips(df,"2024-01")
    counts = {r.reason:r["count"] for r in classified.groupBy("reason").count().collect()}
    assert counts == dict(accepted=4,missing_time=1,invalid_duration=1,outside_month=2,invalid_distance=2,invalid_fare=2)
    assert sum(counts.values()) == df.count()
    clean = accepted_trips(classified,"test")
    unknown = clean.where("pickup_zone_id=999").first()
    assert unknown.pickup_hour == 23 and str(unknown.pickup_date)=="2024-01-31" and unknown.dropoff_zone_id==-1
    stats = aggregate_trips(clean).collect()
    assert sum(r.trip_count for r in stats)==4
    assert sum(r.distance_sum for r in stats)/4==3.0
    assert sum(r.fare_sum for r in stats)/4==12.5
    assert next(r for r in stats if r.pickup_zone_id==161).trip_count==2


def test_nested_deterministic_sampling_and_schema(spark):
    df = source(spark)
    cfg = project_config()
    small = sample_trips(df,cfg,.2)
    large = sample_trips(df,cfg,.8)
    assert small.exceptAll(large).count()==0
    assert small.exceptAll(sample_trips(df.repartition(3),cfg,.2)).count()==0
    assert sample_trips(df,cfg,1).count()==df.count()
    with pytest.raises(ValueError,match="Missing required"):
        sample_trips(df.drop("fare_amount"),cfg,.1)
    with pytest.raises(ValueError):
        sample_trips(df,cfg,0)


def test_december_end():
    assert tuple(map(str,month_bounds("2024-12"))) == ("2024-12-01","2025-01-01")
