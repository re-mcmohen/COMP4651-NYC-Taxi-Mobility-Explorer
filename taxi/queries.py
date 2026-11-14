"""Parameterized queries shared by UI and benchmark; all dates are [start,end)."""
from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class Filters:
    dataset_id: str
    start: date
    end: date
    hour_start: int = 0
    hour_end: int = 24
    zones: tuple[int, ...] | None = None

    def __post_init__(self):
        if self.start >= self.end:
            raise ValueError("End date must be after start date")
        if not 0 <= self.hour_start < self.hour_end <= 24:
            raise ValueError("Hours must satisfy 0 <= start < end <= 24")

    def params(self):
        return {"dataset": self.dataset_id, "start": self.start, "end": self.end,
                "h0": self.hour_start, "h1": self.hour_end,
                "zones": list(self.zones) if self.zones is not None else None}


WHERE = """dataset_id=%(dataset)s AND pickup_date >= %(start)s AND pickup_date < %(end)s
AND pickup_hour >= %(h0)s AND pickup_hour < %(h1)s"""


def group_query(implementation="aggregate", zones=False):
    if implementation not in ("detail", "aggregate"):
        raise ValueError("Unknown query implementation")
    table = "trip_core" if implementation == "detail" else "zone_hourly_stats"
    values = "count(*)::bigint trip_count,sum(trip_distance) distance_sum,sum(fare_amount) fare_sum" if implementation == "detail" else (
        "sum(trip_count)::bigint trip_count,sum(distance_sum) distance_sum,sum(fare_sum) fare_sum")
    extra = " AND pickup_zone_id = ANY(%(zones)s)" if zones else ""
    return f"SELECT pickup_zone_id,{values} FROM {table} WHERE {WHERE}{extra} GROUP BY pickup_zone_id ORDER BY pickup_zone_id"


def groups(conn, filters, implementation="aggregate"):
    return conn.execute(group_query(implementation, filters.zones is not None), filters.params()).fetchall()


def datasets(conn):
    return conn.execute("SELECT * FROM datasets ORDER BY clean_count DESC,published_at DESC").fetchall()


def spatial_zones(conn, longitude, latitude, radius_m):
    if not (-180 <= longitude <= 180 and -90 <= latitude <= 90 and 0 <= radius_m <= 50000):
        raise ValueError("Coordinates out of range or radius outside 0–50,000 m")
    return conn.execute("""SELECT location_id,zone,borough,
        ST_Distance(geog,ST_SetSRID(ST_MakePoint(%s,%s),4326)::geography) distance_m
        FROM taxi_zones WHERE ST_DWithin(geog,ST_SetSRID(ST_MakePoint(%s,%s),4326)::geography,%s)
        ORDER BY distance_m,location_id""", (longitude, latitude, longitude, latitude, radius_m)).fetchall()


def snapshot(conn, filters):
    params = filters.params()
    extra = " AND pickup_zone_id = ANY(%(zones)s)" if filters.zones is not None else ""
    data = groups(conn, filters)
    total = sum(r["trip_count"] for r in data)
    distance = sum(r["distance_sum"] for r in data)
    fare = sum(r["fare_sum"] for r in data)
    hourly = conn.execute(f"""SELECT pickup_hour,sum(trip_count)::bigint trip_count FROM zone_hourly_stats
        WHERE {WHERE}{extra} GROUP BY pickup_hour ORDER BY pickup_hour""", params).fetchall()
    # Calendar, not observed trip dates, defines day-count denominators.
    weekday = conn.execute(f"""WITH calendar AS (
        SELECT d::date AS calendar_date, CASE WHEN extract(isodow FROM d) IN (6,7) THEN 'Weekend' ELSE 'Weekday' END kind
        FROM generate_series(%(start)s::date,%(end)s::date-1,interval '1 day') d), daily AS (
        SELECT pickup_date,sum(trip_count) n FROM zone_hourly_stats WHERE {WHERE}{extra} GROUP BY pickup_date)
        SELECT kind,count(*)::int calendar_days,coalesce(sum(n),0)::bigint trip_count,
        coalesce(sum(n),0)::float8/count(*) trips_per_day
        FROM calendar LEFT JOIN daily ON calendar_date=pickup_date GROUP BY kind ORDER BY kind""", params).fetchall()
    zones = conn.execute("SELECT location_id,zone,borough FROM taxi_zones ORDER BY zone").fetchall()
    geo = conn.execute("""SELECT jsonb_build_object('type','FeatureCollection','features',jsonb_agg(
        jsonb_build_object('type','Feature','geometry',ST_AsGeoJSON(geom)::jsonb,
        'properties',jsonb_build_object('location_id',location_id,'zone',zone,'borough',borough)))) geo
        FROM taxi_zones WHERE geom IS NOT NULL""").fetchone()["geo"]
    mapped_ids = {f["properties"]["location_id"] for f in geo["features"]}
    unmapped = sum(r["trip_count"] for r in data if r["pickup_zone_id"] not in mapped_ids)
    return {"groups": data, "total": total, "avg_distance": distance/total if total else None,
            "avg_fare": fare/total if total else None, "hourly": hourly, "weekday": weekday,
            "zones": zones, "geojson": geo, "unmapped": unmapped}
