from datetime import date
import uuid
import pytest
from psycopg import sql
from taxi.queries import Filters,groups,snapshot,spatial_zones
from benchmarks.run_queries import equivalent
from etl.run_pipeline import publish


def test_filtered_detail_and_aggregate_agree(db):
    dataset = db.execute("SELECT dataset_id FROM datasets ORDER BY clean_count DESC LIMIT 1").fetchone()
    assert dataset, "Run a sample pipeline first"
    for start,end,h0,h1,zones in [(1,2,0,24,None),(1,32,12,13,None),(1,32,0,24,(161,)),(1,32,0,24,())]:
        filt = Filters(dataset["dataset_id"],date(2024,1,start),date(2024,2,1) if end==32 else date(2024,1,end),h0,h1,zones)
        assert equivalent(groups(db,filt,"detail"),groups(db,filt,"aggregate"))
    result = snapshot(db,Filters(dataset["dataset_id"],date(2024,1,1),date(2024,2,1)))
    mapped = {f["properties"]["location_id"] for f in result["geojson"]["features"]}
    assert result["total"] == result["unmapped"]+sum(r["trip_count"] for r in result["groups"] if r["pickup_zone_id"] in mapped)


def test_spatial_units_validity_and_monotonicity(db):
    valid = db.execute("SELECT bool_and(ST_IsValid(geom) AND ST_SRID(geom)=4326) valid FROM taxi_zones WHERE geom IS NOT NULL").fetchone()
    assert valid["valid"]
    for lon,lat,known in [(-73.9855,40.758,230),(-73.7781,40.6413,132)]:
        prev = set()
        for radius in (500,2000,5000):
            matches = spatial_zones(db,lon,lat,radius)
            ids = {r["location_id"] for r in matches}
            assert prev<=ids and known in ids
            prev = ids
    assert not spatial_zones(db,0,0,500)
    with pytest.raises(ValueError):
        spatial_zones(db,200,0,100)


def test_zero_trip_calendar_and_empty_averages(db):
    ds = "test-"+uuid.uuid4().hex
    db.execute("INSERT INTO zone_hourly_stats VALUES (%s,'2024-01-05',0,999,10,30,100)",(ds,))
    out = snapshot(db,Filters(ds,date(2024,1,5),date(2024,1,9)))
    counts = {r["kind"]:r for r in out["weekday"]}
    assert counts["Weekday"]["trips_per_day"]==5
    assert counts["Weekend"]["calendar_days"]==2 and counts["Weekend"]["trips_per_day"]==0
    assert out["unmapped"]==10 and out["avg_distance"]==3
    empty = snapshot(db,Filters(ds,date(2024,1,6),date(2024,1,8)))
    assert empty["total"]==0 and empty["avg_fare"] is None


def test_atomic_replacement_and_failed_republish(db):
    token = uuid.uuid4().hex
    ds,run_id = "test-"+token,str(uuid.uuid4())
    trip,stats = "test_trips_"+token,"test_stats_"+token
    for target,origin in ((trip,"trip_core"),(stats,"zone_hourly_stats")):
        db.execute(sql.SQL("CREATE TABLE {} (LIKE {})").format(sql.Identifier("staging",target),sql.Identifier(origin)))
    db.execute("INSERT INTO pipeline_runs(run_id,dataset_id,status,config) VALUES (%s,%s,'running','{}')",(run_id,ds))
    db.execute(sql.SQL("INSERT INTO {} VALUES (%s,'2024-01-01 00:00','2024-01-01 00:10','2024-01-01',0,999,-1,2,10)").format(sql.Identifier("staging",trip)),(ds,))
    db.execute(sql.SQL("INSERT INTO {} VALUES (%s,'2024-01-01',0,999,1,2,10)").format(sql.Identifier("staging",stats)),(ds,))
    for _ in range(2):
        publish(db,ds,run_id,{"month":"2024-01"},{"accepted":1},{},trip,stats)
    assert db.execute("SELECT count(*) n FROM trip_core WHERE dataset_id=%s",(ds,)).fetchone()["n"]==1
    db.execute(sql.SQL("UPDATE {} SET trip_count=2").format(sql.Identifier("staging",stats)))
    with pytest.raises(ValueError,match="reconciliation"):
        publish(db,ds,run_id,{"month":"2024-01"},{"accepted":1},{},trip,stats)
    assert db.execute("SELECT clean_count FROM datasets WHERE dataset_id=%s",(ds,)).fetchone()["clean_count"]==1


def test_filter_validation():
    with pytest.raises(ValueError):
        Filters("x",date(2024,1,2),date(2024,1,1))
    with pytest.raises(ValueError):
        Filters("x",date(2024,1,1),date(2024,2,1),23,23)
