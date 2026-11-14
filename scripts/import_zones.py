import csv
import json
import zipfile
import shapefile
from pyproj import CRS
from taxi.settings import ROOT
from taxi.db import connect, initialize


def main():
    initialize()
    folder = ROOT / "data/raw/zones"
    folder.mkdir(exist_ok=True)
    with zipfile.ZipFile(ROOT / "data/raw/taxi_zones.zip") as archive:
        for member in archive.infolist():
            target = (folder / member.filename).resolve()
            if not target.is_relative_to(folder.resolve()):
                raise ValueError("Unsafe archive member")
        archive.extractall(folder)
    shp = next(folder.rglob("*.shp"))
    crs = CRS.from_wkt(shp.with_suffix(".prj").read_text())
    srid = crs.to_epsg()
    if not srid:
        raise ValueError(f"Unrecognized zone CRS: {crs}")
    names = list(csv.DictReader((ROOT / "data/raw/taxi_zone_lookup.csv").open(encoding="utf-8-sig")))
    with connect() as conn:
        conn.execute("CREATE TEMP TABLE zone_import(location_id integer, geom geometry)")
        for record in shapefile.Reader(str(shp)).iterShapeRecords():
            conn.execute("INSERT INTO zone_import VALUES (%s, ST_Transform(ST_SetSRID(ST_GeomFromGeoJSON(%s), %s),4326))",
                         (int(record.record.as_dict()["LocationID"]), json.dumps(record.shape.__geo_interface__), srid))
        for row in names:
            conn.execute("""INSERT INTO taxi_zones(location_id,zone,borough,service_zone,geom)
              VALUES (%s,%s,%s,%s,(SELECT ST_Multi(ST_CollectionExtract(ST_MakeValid(ST_UnaryUnion(ST_Collect(geom))),3))
                FROM zone_import WHERE location_id=%s))
              ON CONFLICT(location_id) DO UPDATE SET zone=excluded.zone,borough=excluded.borough,
              service_zone=excluded.service_zone,geom=excluded.geom""",
                         (int(row["LocationID"]), row["Zone"], row["Borough"], row["service_zone"], int(row["LocationID"])))
        counts = conn.execute("SELECT count(*) zones,count(geom) mapped FROM taxi_zones").fetchone()
    report = {"source_epsg": srid, "source_crs": crs.to_string(), "target_epsg": 4326, **counts}
    (ROOT / "data/zone_import.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(report)


if __name__ == "__main__":
    main()
