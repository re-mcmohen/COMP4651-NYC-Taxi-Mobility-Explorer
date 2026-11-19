"""Screen Spark SQL settings, then verify selected settings through publication."""

import argparse
import csv
import json
import os
import random
import statistics
import subprocess
import sys
import time
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

from benchmarks.run_scaling import EXPECTED_ACCEPTED, EXPECTED_ROWS, SHARED

OUT = Path("results/spark-tuning")
MIB = 1024 * 1024
SQL_PREFIX = "spark.sql."
BASE = {
    "files.maxPartitionBytes": 128 * MIB,
    "files.openCostInBytes": 4 * MIB,
    "shuffle.partitions": 8,
    "adaptive.enabled": "true",
    "adaptive.coalescePartitions.enabled": "true",
    "adaptive.coalescePartitions.parallelismFirst": "true",
    "adaptive.advisoryPartitionSizeInBytes": 64 * MIB,
}
PROFILES = {
    "baseline": {},
    **{f"scan-{n}m": {"files.maxPartitionBytes": n * MIB} for n in (4, 8, 16, 32)},
    **{f"shuffle-{n}": {"shuffle.partitions": n} for n in (2, 4, 6, 12, 24, 48)},
    "aqe-off": {"adaptive.enabled": "false"},
    "no-coalesce": {"adaptive.coalescePartitions.enabled": "false"},
    "aqe-target-4m": {"adaptive.coalescePartitions.parallelismFirst": "false",
                      "adaptive.advisoryPartitionSizeInBytes": 4 * MIB},
    "scan-8m-shuffle-12": {"files.maxPartitionBytes": 8 * MIB, "shuffle.partitions": 12},
    "scan-16m-no-coalesce": {"files.maxPartitionBytes": 16 * MIB,
                            "adaptive.coalescePartitions.enabled": "false"},
}
LAYOUTS = {"2c-1g": (2, "1g"), "2c-2g": (2, "2g"), "1c-1g": (1, "1g")}
EVENTS = SHARED / "events-spark-tuning"


def app_environment(workers, layout, folder, config):
    master = os.environ["MASTER_PRIVATE_IP"]
    with urllib.request.urlopen(f"http://{master}:8080/json/", timeout=10) as response:
        state = json.load(response)
    alive = [w for w in state["workers"] if w["state"] == "ALIVE"]
    hosts = {w["host"] for w in alive}
    if state.get("activeapps") or len(hosts) != 3 or master in hosts or any(w["cores"] != 2 for w in alive):
        raise RuntimeError("Expected an idle master with three independent two-core workers")
    cores, heap = LAYOUTS[layout]
    conf = {
        "spark.eventLog.enabled": "true", "spark.eventLog.dir": folder.as_uri(),
        "spark.eventLog.compress": "false", "spark.eventLog.rolling.enabled": "false",
        "spark.scheduler.minRegisteredResourcesRatio": "1.0",
        "spark.ui.showConsoleProgress": "false",
    }
    conf.update({SQL_PREFIX + k: v for k, v in config.items() if k != "shuffle.partitions"})
    return os.environ | {
        "SPARK_CORES_MAX": str(2 * workers), "SPARK_EXECUTOR_CORES": str(cores),
        "SPARK_EXECUTOR_MEMORY": heap, "SPARK_SHUFFLE_PARTITIONS": str(config["shuffle.partitions"]),
        "PYSPARK_SUBMIT_ARGS": " ".join(f"--conf {k}={v}" for k, v in conf.items()) + " pyspark-shell",
    }


def write_rows(file, rows):
    if not rows:
        return
    with file.open("a", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        if stream.tell() == 0:
            writer.writeheader()
        writer.writerows(rows)


def read_rows(file):
    with file.open(newline="", encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


def job_metrics(folder):
    """Attribute successful tasks to trial/phase using Spark job-group properties."""
    groups, task_groups = {}, defaultdict(list)
    executor_cores = {}
    for file in sorted(folder.rglob("*")):
        if not file.is_file() or file.name.startswith("."):
            continue
        with file.open(encoding="utf-8") as stream:
            for line in stream:
                event = json.loads(line)
                name = event["Event"]
                if name == "SparkListenerJobStart":
                    group = (event.get("Properties") or {}).get("spark.jobGroup.id", "application")
                    for stage in event["Stage IDs"]:
                        groups.setdefault(stage, group)
                elif name == "SparkListenerExecutorAdded":
                    entry = event["Executor Info"]
                    executor_cores[event["Executor ID"]] = (entry["Host"], entry["Total Cores"])
                elif name == "SparkListenerTaskEnd" and event["Task End Reason"]["Reason"] == "Success":
                    info = event["Task Info"]
                    if info["Executor ID"] == "driver":
                        continue
                    metrics = event.get("Task Metrics", {})
                    read = metrics.get("Shuffle Read Metrics", {})
                    task_groups[event["Stage ID"]].append(dict(
                        host=info["Host"], launch=info["Launch Time"], finish=info["Finish Time"],
                        rows=metrics.get("Input Metrics", {}).get("Records Read", 0),
                        shuffle_read=read.get("Local Bytes Read", 0) + read.get("Remote Bytes Read", 0),
                        shuffle_write=metrics.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0),
                        run_ms=metrics.get("Executor Run Time", 0), gc_ms=metrics.get("JVM GC Time", 0),
                        disk_spill=metrics.get("Disk Bytes Spilled", 0),
                    ))
    return {stage: (groups.get(stage, "application"), tasks)
            for stage, tasks in task_groups.items()}, executor_cores


def metrics_for(stages, tag, workers, rows):
    from benchmarks.summarize_scaling import sustained_scan_peak

    chosen = [(stage, group, tasks) for stage, (group, tasks) in stages.items()
              if tag is None or group.startswith(tag + "/")]
    if not chosen:
        raise RuntimeError(f"No tasks recorded for {tag}")
    scan_stage, _, scan = max(chosen, key=lambda item: sum(t["rows"] for t in item[2]))
    tasks = [t for _, _, stage_tasks in chosen for t in stage_tasks]
    hosts = Counter(t["host"] for t in tasks)
    if len(hosts) != workers or sum(t["rows"] for t in scan) != rows:
        raise RuntimeError(f"Invalid Spark worker or input proof for {tag}: {hosts}")
    shift = [s for s in chosen if tag is None or s[1].endswith("/aggregate")]
    peak = sustained_scan_peak([dict(records=t["rows"], launch=t["launch"], finish=t["finish"]) for t in scan])
    return dict(host_tasks=dict(hosts), scan_stage=scan_stage, scan_tasks=len(scan),
        nonempty_scan_tasks=sum(t["rows"] > 0 for t in scan), peak_scan_tasks_100ms=peak, total_tasks=len(tasks),
        aggregate_shuffle_read_tasks=sum(t["shuffle_read"] > 0 for _, _, tt in shift for t in tt),
        shuffle_read_bytes=sum(t["shuffle_read"] for t in tasks),
        shuffle_write_bytes=sum(t["shuffle_write"] for t in tasks), executor_run_ms=sum(t["run_ms"] for t in tasks),
        gc_ms=sum(t["gc_ms"] for t in tasks), disk_spill_bytes=sum(t["disk_spill"] for t in tasks))


def measure(spark, config, workload, tag):
    from etl.aggregate_trips import aggregate_trips
    from etl.clean_trips import accepted_trips, classify_trips, sample_trips
    from taxi.settings import project_config

    session = spark.newSession()
    for key, value in config.items():
        session.conf.set(SQL_PREFIX + key, str(value))
    context = session.sparkContext
    project = project_config()
    source = SHARED / "raw" / ("replay-split" if workload == "4x" else "split")
    classified = clean = aggregate = None
    try:
        context.setJobGroup(f"{tag}/classify", "Read and classify NYC taxi trips")
        start = time.perf_counter()
        raw = session.read.parquet(str(source))
        classified = classify_trips(sample_trips(raw, project, 1.0), project["month"]).cache()
        reasons = {row["reason"]: row["count"] for row in classified.groupBy("reason").count().collect()}
        scanned = time.perf_counter()
        context.setJobGroup(f"{tag}/clean", "Materialize clean trips")
        clean = accepted_trips(classified, "spark-tuning").cache()
        accepted = clean.count()
        cleaned = time.perf_counter()
        context.setJobGroup(f"{tag}/aggregate", "Materialize hourly regional aggregates")
        aggregate = aggregate_trips(clean).cache()
        groups = aggregate.count()
        end = time.perf_counter()
        context.setJobGroup(f"{tag}/verify", "Verify aggregate checksums")
        totals = aggregate.selectExpr("sum(trip_count)", "sum(distance_sum)", "sum(fare_sum)").first()
        copies = 4 if workload == "4x" else 1
        if (sum(reasons.values()), accepted, groups, totals[0]) != (
                copies * EXPECTED_ROWS, copies * EXPECTED_ACCEPTED, 73_902, accepted):
            raise RuntimeError(f"Unexpected taxi result in {tag}")
        return dict(input_rows=sum(reasons.values()), accepted=accepted, groups=groups, reasons=reasons,
            distance_sum=totals[1], fare_sum=totals[2], classify_seconds=scanned - start,
            materialize_seconds=cleaned - scanned, aggregate_seconds=end - cleaned, compute_seconds=end - start)
    finally:
        for dataframe in (aggregate, clean, classified):
            if dataframe is not None:
                dataframe.unpersist(blocking=True)
        context.setLocalProperty("spark.jobGroup.id", None)
        context.setLocalProperty("spark.job.description", None)


def screen(workers, layout, repeat, pilot=False):
    from etl.run_pipeline import create_spark

    output = OUT / ("pilot.csv" if pilot else "screen.csv")
    profiles = list(PROFILES) if layout == "2c-1g" else ["baseline"]
    if pilot:
        profiles = profiles[:2]
    if output.exists():
        done = [(r["workload"], r["profile"]) for r in read_rows(output)
                if int(r["workers"]) == workers and r["layout"] == layout and int(r["repeat"]) == repeat]
        if done:
            expected = {(workload, profile) for workload in ("1x", "4x") for profile in profiles}
            if len(done) != len(expected) or set(done) != expected:
                raise RuntimeError(f"Incomplete or duplicate screening results for {workers}, {layout}, {repeat}")
            return
    app_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    folder = EVENTS / app_id
    folder.mkdir(parents=True)
    OUT.mkdir(parents=True, exist_ok=True)
    os.environ.update(app_environment(workers, layout, folder, BASE))
    spark = create_spark()
    cases = [(workload, profile) for workload in ("1x", "4x") for profile in profiles]
    random.Random(46510 + repeat).shuffle(cases)
    results = []
    try:
        for workload in ("1x", "4x"):
            tag = f"{app_id}-warm-{workload}"
            measure(spark, BASE, workload, tag)
        for index, (workload, profile) in enumerate(cases, 1):
            tag = f"{app_id}-{index}"
            config = BASE | PROFILES[profile]
            timing = measure(spark, config, workload, tag)
            row = dict(trial=tag, app=app_id, order=index, repeat=repeat, workers=workers, layout=layout,
                       workload=workload, profile=profile, config=config) | timing
            results.append(row)
            print(json.dumps(row), flush=True)
    finally:
        spark.stop()
    stages, executors = job_metrics(folder)
    wanted = 2 * workers // LAYOUTS[layout][0]
    if len(executors) != wanted or len({host for host, _ in executors.values()}) != workers:
        raise RuntimeError(f"Wrong executor layout: {executors}")
    for row in results:
        row.update(metrics_for(stages, row["trial"], workers, row["input_rows"]))
        row["executors"] = executors
    write_rows(output, results)


def choose(screen_rows):
    buckets = defaultdict(list)
    for row in screen_rows:
        if row["workload"] == "1x" and row["layout"] == "2c-1g":
            buckets[int(row["workers"]), row["profile"]].append(float(row["compute_seconds"]))
    ranking = {}
    for workers in (2, 3):
        options = [(statistics.median(times), profile) for (count, profile), times in buckets.items()
                   if count == workers and profile != "baseline" and len(times) >= 3]
        ranking[workers] = sorted(options)[:2]
    return ranking


def end_to_end():
    from psycopg import sql
    from taxi.db import connect

    selected = choose(read_rows(OUT / "screen.csv"))
    (OUT / "selection.json").write_text(json.dumps(selected, indent=2))
    # An isolated database keeps the production schema and a constant starting state.
    db = "taxi_spark_tuning"
    marker = "Disposable database owned by benchmarks.run_spark_tuning"
    with connect(autocommit=True) as conn:
        found = conn.execute(
            "SELECT shobj_description(oid, 'pg_database') AS marker FROM pg_database WHERE datname=%s",
            (db,),
        ).fetchone()
        if found is None:
            conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db)))
            conn.execute(sql.SQL("COMMENT ON DATABASE {} IS {}").format(sql.Identifier(db), sql.Literal(marker)))
        elif found["marker"] != marker:
            raise RuntimeError(f"Refusing to reset the existing database {db!r}")
    cases = [(w, profile) for w in (2, 3) for profile in ("baseline", *(name for _, name in selected[w]))]
    report_root = Path("results/pipeline")
    output = OUT / "pipeline.csv"
    done = {(int(r["workers"]), r["profile"], int(r["repeat"])) for r in read_rows(output)} if output.exists() else set()
    for repeat, order in enumerate((cases, cases[::-1], cases[2:] + cases[:2]), 1):
        for workers, profile in order:
            if (workers, profile, repeat) in done:
                continue
            trial = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
            events = EVENTS / trial
            events.mkdir()
            config = BASE | PROFILES[profile]
            env = app_environment(workers, "2c-1g", events, config) | {
                "PGDATABASE": db, "JDBC_PARTITIONS": str(2 * workers),
                "TAXI_OUTPUT_URI": (SHARED / "spark-tuning-processed").as_uri(),
            }
            with connect(dbname=db, autocommit=True) as conn:
                if conn.execute("SELECT to_regclass('public.trip_core') AS name").fetchone()["name"]:
                    conn.execute("TRUNCATE trip_core, zone_hourly_stats, datasets, pipeline_runs")
            source = SHARED / "raw" / "split"
            prior = set(report_root.glob("*/run.json"))
            logs = OUT / "pipeline-trials" / trial
            logs.mkdir(parents=True)
            tick = time.perf_counter()
            with (logs / "process.log").open("w", encoding="utf-8") as stream:
                subprocess.run([sys.executable, "-m", "etl.run_pipeline", "--dataset", "spark-tuning-" + trial,
                                "--input", str(source)], env=env, stdout=stream, stderr=subprocess.STDOUT, check=True)
            wall = time.perf_counter() - tick
            (result,) = set(report_root.glob("*/run.json")) - prior
            report = json.loads(result.read_text())
            (logs / "pipeline.json").write_text(json.dumps(report, indent=2))
            if (report["quality"]["input"], report["quality"]["accepted"], report["quality"]["aggregate_rows"]) != (
                    EXPECTED_ROWS, EXPECTED_ACCEPTED, 73_902):
                raise RuntimeError(f"Unexpected pipeline result for {trial}")
            stages, _ = job_metrics(events)
            row = dict(trial=trial, workers=workers, profile=profile, repeat=repeat, config=config,
                jdbc_partitions=2 * workers, wall_seconds=wall) | report["timings"] | metrics_for(stages, None, workers, EXPECTED_ROWS)
            write_rows(output, [row])
            print(json.dumps(row), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    screening = commands.add_parser("screen")
    screening.add_argument("workers", type=int, choices=(2, 3))
    screening.add_argument("repeat", type=int, choices=(1, 2, 3))
    screening.add_argument("--layout", choices=LAYOUTS, default="2c-1g")
    screening.add_argument("--pilot", action="store_true")
    commands.add_parser("end-to-end")
    args = parser.parse_args()
    if args.command == "screen":
        if args.workers == 2 and args.layout == "1c-1g":
            parser.error("The one-core layout requires all three workers in this deployment")
        screen(args.workers, args.layout, args.repeat, args.pilot)
    else:
        end_to_end()


if __name__ == "__main__":
    main()
