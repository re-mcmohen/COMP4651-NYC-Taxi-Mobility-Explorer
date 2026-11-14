"""Fresh Spark process for every E1 run. Reproducible nested samples, real JDBC writes."""
import argparse
import csv
import json
import os
import platform
import subprocess
import sys
import hashlib
from pathlib import Path
from datetime import datetime, timezone
import psutil
from taxi.settings import ROOT, NATIVE_ROOT
from taxi.db import connect
from benchmarks.run_queries import run as query_run


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick",action="store_true",help="one ETL repetition; query repeats remain 20")
    args = parser.parse_args()
    config = json.loads((ROOT / "config/benchmark.json").read_text())
    if args.quick:
        config["etl_repeats"] = 1
    out = ROOT / "results" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out.mkdir(parents=True)
    environment = dict(os=platform.platform(),python=sys.version,cpu=platform.processor(),
                       logical_cpus=os.cpu_count(),memory_bytes=psutil.virtual_memory().total,
                       spark_master=os.getenv("SPARK_MASTER","local[2]"),cache="database-warm",
                       etl_timing="Spark startup separate; clean_aggregate includes input scan, hash sample, quality and materialization; JDBC and publish separate",
                       query_timing="same connection, execute + fetchall, randomized alternating pair, equality checked before timing")
    with connect() as conn:
        environment["database_versions"] = conn.execute("SELECT version() postgres,postgis_full_version() postgis").fetchone()
    environment["resources"] = {key:os.getenv(key,default) for key,default in {
        "SPARK_DRIVER_MEMORY":"2g","SPARK_SHUFFLE_PARTITIONS":"4","JDBC_PARTITIONS":"2"}.items()}
    from importlib.metadata import version
    environment["package_versions"] = {package:version(package) for package in ("pyspark","pyarrow","psycopg","pandas","streamlit")}
    java = subprocess.run([str(Path(os.environ["JAVA_HOME"])/"bin/java") if os.getenv("JAVA_HOME") else "java","-version"],capture_output=True,text=True)
    environment["java_version"] = java.stderr.strip()
    environment["code_sha256"] = {str(p.relative_to(ROOT)).replace("\\","/"):hashlib.sha256(p.read_bytes()).hexdigest()
        for folder in ("taxi","etl","benchmarks","scripts","db","config") for p in sorted((ROOT/folder).rglob("*"))
        if p.is_file() and p.suffix in (".py",".sql",".json")}
    environment["measurement_notes"] = os.getenv("TAXI_BENCHMARK_NOTES","Shared workstation, uncontrolled background OS activity; app should be idle while measuring.")
    (out / "config.json").write_text(json.dumps(dict(config=config,environment=environment),indent=2),encoding="utf-8")
    subprocess.run([sys.executable,"-m","scripts.prepare_samples"],check=True,cwd=ROOT)
    records = []
    for fraction in config["fractions"]:
        dataset = f"yellow-2024-01-s{round(fraction*1000000)}"
        for repeat in range(config["etl_repeats"]):
            print(f"ETL {dataset}, repetition {repeat+1}",flush=True)
            with (out / f"etl_{fraction}_{repeat}.log").open("w",encoding="utf-8") as log:
                sample = NATIVE_ROOT / f"data/sample/s{round(fraction*1000000)}/trips"
                subprocess.run([sys.executable,"-m","etl.run_pipeline","--dataset",dataset,"--input",str(sample)],
                               check=True,cwd=ROOT,stdout=log,stderr=log,env=os.environ | {"PYTHONUTF8":"1"})
            with connect() as conn:
                row = conn.execute("SELECT * FROM pipeline_runs WHERE dataset_id=%s AND status='success' ORDER BY started_at DESC LIMIT 1",(dataset,)).fetchone()
            record = dict(dataset_id=dataset,fraction=fraction,repeat=repeat,run_id=str(row["run_id"]),
                          input_rows=row["quality"]["input"],clean_rows=row["quality"]["accepted"],
                          status=row["status"],**row["timings"])
            record["rows_per_second"] = record["input_rows"]/record["clean_aggregate_seconds"]
            records.append(record)
            with (out / "etl_runs.csv").open("w",newline="",encoding="utf-8") as stream:
                writer = csv.DictWriter(stream,fieldnames=list(records[0]))
                writer.writeheader(); writer.writerows(records)
    query_run(dataset,out,config)
    from benchmarks.plot_results import render
    render(out)
    print(f"Measured results: {out}")


if __name__ == "__main__":
    main()
