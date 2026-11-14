import argparse
import csv
import json
import math
import random
import statistics
import time
from dataclasses import asdict, replace
from datetime import timedelta
from pathlib import Path
from taxi.settings import ROOT
from taxi.db import connect
from taxi.queries import Filters, groups, group_query, spatial_zones


def equivalent(left, right, relative=1e-9, absolute=1e-6):
    if len(left) != len(right):
        return False
    return all(a["pickup_zone_id"] == b["pickup_zone_id"] and a["trip_count"] == b["trip_count"]
               and all(math.isclose(float(a[k]),float(b[k]),rel_tol=relative,abs_tol=absolute) for k in ("distance_sum","fare_sum"))
               for a,b in zip(left,right))


def run(dataset_id, output, config=None):
    config = config or json.loads((ROOT / "config/benchmark.json").read_text())
    output = Path(output)
    output.mkdir(parents=True,exist_ok=True)
    (output / "plans").mkdir(exist_ok=True)
    rng = random.Random(config["order_seed"])
    records = []
    with connect() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        dataset = conn.execute("SELECT * FROM datasets WHERE dataset_id=%s",(dataset_id,)).fetchone()
        if dataset is None:
            raise ValueError("Dataset is not published")
        start,end = dataset["date_start"],dataset["date_end"]
        base = Filters(dataset_id,start,end)
        scopes = [("day_hour",replace(base,end=start+timedelta(days=1),hour_start=12,hour_end=13)),
                  ("day",replace(base,end=start+timedelta(days=1))),("all",base)]
        for scope, filt in scopes:
            for zone_label, zone_ids in (("all_zones",None),("fixed_zone",(config["fixed_zone"],))):
                filt = replace(filt,zones=zone_ids)
                expected = groups(conn,filt,"detail")
                actual = groups(conn,filt,"aggregate")
                if not equivalent(expected,actual,config["float_rel_tolerance"],config["float_abs_tolerance"]):
                    raise AssertionError(f"Query mismatch: {scope}/{zone_label}")
                for _ in range(config["warmups"]):
                    for impl in ("detail","aggregate"):
                        groups(conn,filt,impl)
                for iteration in range(config["query_repeats"]):
                    impls = ["detail","aggregate"]
                    rng.shuffle(impls)
                    for order,impl in enumerate(impls):
                        tick = time.perf_counter()
                        rows = groups(conn,filt,impl)
                        elapsed = (time.perf_counter()-tick)*1000
                        ok = equivalent(expected,rows,config["float_rel_tolerance"],config["float_abs_tolerance"])
                        records.append(dict(dataset_id=dataset_id,clean_rows=dataset["clean_count"],scope=scope,zones=zone_label,
                            implementation=impl,iteration=iteration,order=order,elapsed_ms=elapsed,returned_rows=len(rows),
                            correct=ok,cache="database-warm; no application cache",parameters=json.dumps(asdict(filt),default=str)))
                        if not ok:
                            raise AssertionError("Measured query returned unexpected results")
                for impl in ("detail","aggregate"):
                    plan = conn.execute("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) "+group_query(impl,zone_ids is not None),filt.params()).fetchone()
                    (output / "plans" / f"{scope}_{zone_label}_{impl}.json").write_text(json.dumps(plan,default=str,indent=2),encoding="utf-8")
        spatial = []
        for label,lon,lat in (("Times Square",-73.9855,40.758),("JFK Airport",-73.7781,40.6413)):
            previous = set()
            for radius in sorted(config["spatial_radii_m"]):
                rows = spatial_zones(conn,lon,lat,radius)
                ids = {row["location_id"] for row in rows}
                assert previous <= ids
                previous = ids
                spatial.append(dict(place=label,radius_m=radius,zone_ids=sorted(ids)))
        (output / "spatial_checks.json").write_text(json.dumps(spatial,indent=2),encoding="utf-8")
        storage = conn.execute("SELECT pg_total_relation_size('trip_core') detail_bytes,pg_total_relation_size('zone_hourly_stats') aggregate_bytes").fetchone()
        (output / "dataset.json").write_text(json.dumps(dataset | {"storage_all_datasets":storage},default=str,indent=2),encoding="utf-8")
    with (output / "query_runs.csv").open("w",newline="",encoding="utf-8") as stream:
        writer = csv.DictWriter(stream,fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
    return records


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--dataset",default="yellow-2024-01-full")
    p.add_argument("--output",default=str(ROOT / "results/query-only"))
    a = p.parse_args()
    run(a.dataset,a.output)
