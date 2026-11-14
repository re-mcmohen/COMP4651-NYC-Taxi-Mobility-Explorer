"""Materialize nested hash samples before timing ETL; no trip collect to driver."""
import json
from taxi.settings import ROOT, NATIVE_ROOT, project_config
from etl.run_pipeline import create_spark
from etl.clean_trips import sample_trips
from scripts.download_data import sha256


def main():
    cfg = project_config()
    benchmark = json.loads((ROOT / "config/benchmark.json").read_text())
    source = NATIVE_ROOT / "data/raw/yellow_tripdata_2024-01.parquet"
    digest = sha256(source)
    spark = create_spark()
    try:
        raw = spark.read.parquet(str(source)).select(*cfg["required_columns"]).cache()
        for fraction in benchmark["fractions"]:
            folder = NATIVE_ROOT / f"data/sample/s{round(fraction*1000000)}"
            manifest = folder / "manifest.json"
            if manifest.exists():
                old = json.loads(manifest.read_text())
                if old["source_sha256"] == digest and old["seed"] == cfg["sample_seed"] and old["fraction"] == fraction:
                    if all(sha256(folder / name)==checksum for name,checksum in old["parquet_sha256"].items()):
                        print(f"Verified {folder}: {old['rows']} rows",flush=True)
                        continue
                raise ValueError(f"Existing sample differs from pinned input/config: {folder}")
            sample = sample_trips(raw,cfg,fraction).cache()
            count = sample.count()
            sample.write.mode("errorifexists").parquet((folder / "trips").as_uri())
            checksums = {str(p.relative_to(folder)).replace("\\","/"):sha256(p) for p in sorted((folder / "trips").glob("*.parquet"))}
            manifest.write_text(json.dumps(dict(source_sha256=digest,seed=cfg["sample_seed"],fraction=fraction,rows=count,
                rule="pmod(xxhash64(original required fields,seed),1000000)<floor(fraction*1000000)",
                parquet_sha256=checksums),indent=2),encoding="utf-8")
            sample.unpersist()
            print(f"Materialized {folder}: {count} rows",flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
