import argparse
import json
import os
import re
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from psycopg import sql
from psycopg.types.json import Jsonb
from taxi.settings import ROOT, NATIVE_ROOT, project_config, jdbc_config
from taxi.db import connect, initialize
from scripts.download_data import sha256
from etl.clean_trips import sample_trips, classify_trips, accepted_trips, month_bounds
from etl.aggregate_trips import aggregate_trips


def create_spark():
    from pyspark.sql import SparkSession
    os.environ["PYSPARK_PYTHON"] = str(NATIVE_ROOT / ".venv/Scripts/python.exe") if os.name == "nt" else sys.executable
    if os.name == "nt":
        os.environ["SPARK_HOME"] = str(NATIVE_ROOT / ".venv/Lib/site-packages/pyspark")
    jar = NATIVE_ROOT / ".runtime/downloads/postgresql-42.7.8.jar"
    if not jar.exists() and os.name != "nt":
        jar = Path("/opt/taxi-jars/postgresql-42.7.8.jar")
    master = os.getenv("SPARK_MASTER", "local[2]")
    builder = (SparkSession.builder.appName("NYC Taxi Mobility Explorer")
        .master(master)
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.local.dir", str(NATIVE_ROOT / "data/spark"))
        .config("spark.sql.warehouse.dir", (NATIVE_ROOT / "data/spark/warehouse").as_uri())
        .config("spark.jars.ivy", str(NATIVE_ROOT / ".cache/ivy"))
        .config("spark.speculation", "false").config("spark.task.maxFailures", "1")
        .config("spark.ui.enabled", "false"))
    if master.startswith("local"):
        builder = builder.config("spark.driver.extraClassPath",str(jar)).config("spark.executor.extraClassPath",str(jar))
    else:
        builder = builder.config("spark.jars",str(jar))
    for key, env in [("spark.driver.host", "SPARK_DRIVER_HOST"), ("spark.driver.bindAddress", "SPARK_DRIVER_BIND_ADDRESS")]:
        if os.getenv(env):
            builder = builder.config(key, os.environ[env])
    for key, env in [("spark.cores.max","SPARK_CORES_MAX"),("spark.executor.cores","SPARK_EXECUTOR_CORES"),
                     ("spark.executor.memory","SPARK_EXECUTOR_MEMORY"),("spark.driver.port","SPARK_DRIVER_PORT"),
                     ("spark.blockManager.port","SPARK_BLOCKMANAGER_PORT")]:
        if os.getenv(env):
            builder = builder.config(key,os.environ[env])
    # Additional cluster connector jars supplied on every node via the image.
    if os.getenv("SPARK_EXTRA_JARS"):
        builder = builder.config("spark.jars", str(jar) + "," + os.environ["SPARK_EXTRA_JARS"])
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def stage_name(kind, run_id):
    return f"{kind}_{run_id.replace('-', '')}"


def publish(conn, dataset_id, run_id, config, quality, timings, trip_stage, stats_stage):
    trip = sql.Identifier("staging", trip_stage)
    stats = sql.Identifier("staging", stats_stage)
    counts = conn.execute(sql.SQL("SELECT count(*) n FROM {} WHERE dataset_id=%s").format(trip), (dataset_id,)).fetchone()
    total = conn.execute(sql.SQL("SELECT coalesce(sum(trip_count),0) n FROM {}").format(stats)).fetchone()
    if counts["n"] != quality["accepted"] or total["n"] != counts["n"]:
        raise ValueError("Staging count reconciliation failed; previous dataset preserved")
    mismatch = conn.execute(sql.SQL("""WITH actual AS (
      SELECT pickup_date,pickup_hour,pickup_zone_id,count(*) trip_count,sum(trip_distance) distance_sum,sum(fare_amount) fare_sum
      FROM {} GROUP BY 1,2,3)
      SELECT count(*) n FROM actual a FULL JOIN {} b USING(pickup_date,pickup_hour,pickup_zone_id)
      WHERE a.trip_count IS DISTINCT FROM b.trip_count
      OR abs(a.distance_sum-b.distance_sum)>1e-6+1e-9*abs(a.distance_sum)
      OR abs(a.fare_sum-b.fare_sum)>1e-6+1e-9*abs(a.fare_sum)""").format(trip, stats)).fetchone()
    if mismatch["n"]:
        raise ValueError("Staging grouped sums disagree")
    for table in ("trip_core", "zone_hourly_stats"):
        conn.execute(sql.SQL("DELETE FROM {} WHERE dataset_id=%s").format(sql.Identifier(table)), (dataset_id,))
    conn.execute(sql.SQL("INSERT INTO trip_core SELECT * FROM {}").format(trip))
    conn.execute(sql.SQL("INSERT INTO zone_hourly_stats SELECT * FROM {}").format(stats))
    start, end = month_bounds(config["month"])
    conn.execute("""INSERT INTO datasets(dataset_id,run_id,config,quality,clean_count,date_start,date_end)
      VALUES(%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(dataset_id) DO UPDATE SET run_id=excluded.run_id,
      published_at=now(),config=excluded.config,quality=excluded.quality,clean_count=excluded.clean_count,
      date_start=excluded.date_start,date_end=excluded.date_end""",
      (dataset_id, run_id, Jsonb(config), Jsonb(quality), quality["accepted"], start, end))
    conn.execute("UPDATE pipeline_runs SET status='success',finished_at=now(),quality=%s,timings=%s WHERE run_id=%s",
                 (Jsonb(quality), Jsonb(timings), run_id))


def run(dataset_id, fraction=1.0, input_uri=None):
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", dataset_id):
        raise ValueError("dataset_id must contain 1–80 letters, digits, _ or -")
    if not 0 < fraction <= 1:
        raise ValueError("fraction must be in (0,1]")
    initialize()
    run_id = str(uuid.uuid4())
    cfg = project_config() | {"dataset_id": dataset_id, "fraction": fraction,
        "spark_master": os.getenv("SPARK_MASTER", "local[2]"),
        "shuffle_partitions": int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4")),
        "jdbc_partitions": int(os.getenv("JDBC_PARTITIONS", "2")),
        "sampling": "pmod(xxhash64(required original fields,seed),modulus)<floor(fraction*modulus)",
        "timestamp_semantics": "New York wall-clock TIMESTAMP_NTZ; January has no DST transition"}
    source = input_uri or os.getenv("TAXI_INPUT_URI") or str(NATIVE_ROOT / "data/raw/yellow_tripdata_2024-01.parquet")
    cfg["input_uri"] = source
    if Path(source).is_file():
        cfg["input_sha256"] = sha256(source)
    elif (Path(source).parent / "manifest.json").is_file():
        cfg["sample_manifest"] = json.loads((Path(source).parent / "manifest.json").read_text())
        for name,digest in cfg["sample_manifest"]["parquet_sha256"].items():
            if sha256(Path(source).parent / name) != digest:
                raise ValueError("Prepared sample checksum mismatch")
    else:
        manifest = ROOT / "data/manifest.json"
        cfg["input_manifest"] = json.loads(manifest.read_text()) if manifest.exists() else None
    trip_stage, stats_stage = stage_name("trips", run_id), stage_name("stats", run_id)
    spark = None
    published = False
    overall = time.perf_counter()
    timings = {}
    # Session lock survives staging commits; two publishers for the same batch cannot overlap.
    with connect(autocommit=True) as lock:
        if not lock.execute("SELECT pg_try_advisory_lock(hashtextextended(%s,0)) locked", (dataset_id,)).fetchone()["locked"]:
            raise RuntimeError("Another pipeline is running for this dataset")
        lock.execute("INSERT INTO pipeline_runs(run_id,dataset_id,status,config) VALUES (%s,%s,'running',%s)",
                     (run_id, dataset_id, Jsonb(cfg)))
        try:
            for target, original in ((trip_stage, "trip_core"), (stats_stage, "zone_hourly_stats")):
                lock.execute(sql.SQL("CREATE UNLOGGED TABLE {} (LIKE {} INCLUDING DEFAULTS INCLUDING CONSTRAINTS)")
                             .format(sql.Identifier("staging", target), sql.Identifier(original)))
            tick = time.perf_counter()
            spark = create_spark()
            timings["spark_start_seconds"] = time.perf_counter() - tick
            cfg["spark_version"] = spark.version
            tick = time.perf_counter()
            raw = spark.read.parquet(source)
            classified = classify_trips(sample_trips(raw, cfg, fraction), cfg["month"]).cache()
            quality = {row["reason"]: row["count"] for row in classified.groupBy("reason").count().collect()}
            quality.setdefault("accepted", 0)
            quality["input"] = sum(quality.values())
            quality["rejected"] = quality["input"] - quality["accepted"]
            clean = accepted_trips(classified, dataset_id).cache()
            stats = aggregate_trips(clean).cache()
            clean.count()
            quality["aggregate_rows"] = stats.count()
            timings["clean_aggregate_seconds"] = time.perf_counter() - tick
            if quality["accepted"] == 0:
                raise ValueError("No valid trips; previous dataset preserved")
            tick = time.perf_counter()
            output = os.getenv("TAXI_OUTPUT_URI", (NATIVE_ROOT / "data/processed").as_uri()).rstrip("/") + f"/{dataset_id}/{run_id}"
            clean.write.mode("errorifexists").parquet(output + "/trips")
            stats.write.mode("errorifexists").parquet(output + "/hourly")
            timings["parquet_write_seconds"] = time.perf_counter() - tick
            cfg["output_uri"] = output
            url, props = jdbc_config()
            tick = time.perf_counter()
            for df, target, original in ((clean, trip_stage, "trip_core"), (stats, stats_stage, "zone_hourly_stats")):
                columns = [r["column_name"] for r in lock.execute(
                    "SELECT column_name FROM information_schema.columns WHERE table_schema='public' AND table_name=%s ORDER BY ordinal_position",
                    (original,)).fetchall()]
                (df.select(*columns).coalesce(cfg["jdbc_partitions"]).write
                 .jdbc(url, f"staging.{target}", mode="append", properties=props))
            timings["jdbc_write_seconds"] = time.perf_counter() - tick
            tick = time.perf_counter()
            timings["end_to_end_seconds"] = time.perf_counter() - overall
            with connect() as conn:
                publish(conn, dataset_id, run_id, cfg, quality, timings, trip_stage, stats_stage)
            published = True
            timings["validation_publish_seconds"] = time.perf_counter() - tick
            timings["end_to_end_seconds"] = time.perf_counter() - overall
            lock.execute("UPDATE pipeline_runs SET config=%s,timings=%s WHERE run_id=%s", (Jsonb(cfg), Jsonb(timings), run_id))
            lock.execute("ANALYZE trip_core")
            lock.execute("ANALYZE zone_hourly_stats")
            report = {"run_id": run_id, "status": "success", "config": cfg, "quality": quality, "timings": timings}
            out = ROOT / "results/pipeline" / run_id
            out.mkdir(parents=True, exist_ok=True)
            (out / "run.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
            print(json.dumps(report, indent=2), flush=True)
            return report
        except Exception as exc:
            if not published:
                lock.execute("UPDATE pipeline_runs SET status='failed',finished_at=now(),error=%s WHERE run_id=%s", (str(exc)[:8000], run_id))
            else:
                lock.execute("UPDATE pipeline_runs SET error=%s WHERE run_id=%s", ("Post-publication reporting error: "+str(exc)[:7900],run_id))
            raise
        finally:
            for target in (trip_stage, stats_stage):
                lock.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier("staging", target)))
            if spark:
                spark.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", default="yellow-2024-01-full")
    parser.add_argument("--fraction", type=float, default=1)
    parser.add_argument("--input")
    args = parser.parse_args()
    run(args.dataset, args.fraction, args.input)


if __name__ == "__main__":
    main()
