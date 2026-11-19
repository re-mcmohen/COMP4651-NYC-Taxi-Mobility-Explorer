"""Measure taxi ETL scaling on EC2 with the project Spark Standalone deployment."""

import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

from benchmarks.run_cluster import digest, task_evidence

SOURCE_SHA256 = "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510"
EXPECTED_ROWS = 2_964_624
EXPECTED_ACCEPTED = 2_870_059
SHARED = Path("/project/data/shared")
SOURCE_NAME = "yellow_tripdata_2024-01.parquet"
RESULTS = Path("results/scaling")
PROFILES = ("original", "split", "split-jdbc")


def prepare(source):
    import pyarrow as pa
    import pyarrow.parquet as pq

    start = time.perf_counter()
    if digest(source) != SOURCE_SHA256:
        raise ValueError("Unexpected source checksum")
    root = SHARED / "raw"
    shutil.copyfile(source, root / SOURCE_NAME)
    split = root / "split"
    split.mkdir()
    parquet = pq.ParquetFile(source)
    files = []
    split_start = time.perf_counter()
    # Keep source order, all fields and duplicates. Validate lossless round-tripping
    # before any benchmark, outside the timed region.
    for number, batch in enumerate(parquet.iter_batches(batch_size=125_000)):
        path = split / f"part-{number:03d}.parquet"
        table = pa.Table.from_batches([batch])
        pq.write_table(table, path, compression="snappy", store_schema=True)
        if not pq.read_table(path).equals(table):
            raise ValueError(f"Changed source records while preparing {path}")
        files.append(dict(name=path.name, rows=batch.num_rows, bytes=path.stat().st_size, sha256=digest(path)))
    if sum(file["rows"] for file in files) != EXPECTED_ROWS:
        raise ValueError("Unexpected row count after preparation")
    split_seconds = time.perf_counter() - split_start

    for name, paths in (("original", [root / SOURCE_NAME]), ("split", sorted(split.glob("*.parquet")))):
        replay = root / f"replay-{name}"
        replay.mkdir()
        for copy in range(4):
            for path in paths:
                os.link(path, replay / f"{copy}-{path.name}")
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / "inputs.json").write_text(json.dumps(dict(source_sha256=SOURCE_SHA256,
        source_rows=EXPECTED_ROWS, source_bytes=source.stat().st_size,
        source_row_groups=parquet.num_row_groups, source_codec=parquet.metadata.row_group(0).column(0).compression,
        split_codec="SNAPPY", split_files=files, replay_copies=4,
        split_and_verify_seconds=split_seconds, prepare_seconds=time.perf_counter() - start), indent=2))


def compute(source):
    """Run project transforms without output I/O on a four-copy replay workload."""
    from etl.aggregate_trips import aggregate_trips
    from etl.clean_trips import accepted_trips, classify_trips, sample_trips
    from etl.run_pipeline import create_spark
    from taxi.settings import project_config

    spark = create_spark()
    config = project_config()
    start = time.perf_counter()
    try:
        raw = spark.read.parquet(source)
        classified = classify_trips(sample_trips(raw, config, 1.0), config["month"]).cache()
        reasons = {r["reason"]: r["count"] for r in classified.groupBy("reason").count().collect()}
        clean = accepted_trips(classified, "replay").cache()
        stats = aggregate_trips(clean).cache()
        accepted = clean.count()
        groups = stats.count()
        seconds = time.perf_counter() - start
        # Inspect real aggregates outside the timed interval.
        totals = stats.selectExpr("sum(trip_count)", "sum(distance_sum)", "sum(fare_sum)").first()
        print(json.dumps(dict(quality=dict(input=sum(reasons.values()), accepted=accepted,
            aggregate_rows=groups, trip_count=totals[0], distance_sum=totals[1], fare_sum=totals[2],
            reasons=reasons), timings=dict(clean_aggregate_seconds=seconds))), flush=True)
    finally:
        spark.stop()


def scan_evidence(events):
    stages = defaultdict(list)
    for path in events.rglob("*"):
        if not path.is_file() or path.name.startswith("."):
            continue
        with path.open(encoding="utf-8") as log:
            for line in log:
                event = json.loads(line)
                if event["Event"] != "SparkListenerTaskEnd" or event["Task End Reason"]["Reason"] != "Success":
                    continue
                info = event["Task Info"]
                metrics = event.get("Task Metrics", {}).get("Input Metrics", {})
                records = metrics.get("Records Read", 0)
                key = f'{event["Stage ID"]}.{event["Stage Attempt ID"]}'
                stages[key].append(dict(host=info["Host"], records=records,
                    bytes=metrics.get("Bytes Read", 0), launch=info["Launch Time"], finish=info["Finish Time"]))
    stage_id = max(stages, key=lambda key: sum(task["records"] for task in stages[key]))
    tasks = stages[stage_id]
    reading = [task for task in tasks if task["records"]]
    points = [(task["launch"], 1) for task in reading] + [(task["finish"], -1) for task in reading]
    current = peak = 0
    for _, change in sorted(points):
        current += change
        peak = max(peak, current)
    return dict(stage=stage_id, stage_tasks=len(tasks), input_tasks=len(reading), input_task_peak=peak,
        input_records=sum(task["records"] for task in tasks), input_bytes=sum(task["bytes"] for task in tasks),
        input_tasks_by_host=dict(Counter(task["host"] for task in reading)), tasks=tasks)


def trial(index, workers, profile, repeat, warmup, replay):
    master = os.environ["MASTER_PRIVATE_IP"]
    with urllib.request.urlopen(f"http://{master}:8080/json/", timeout=10) as response:
        state = json.load(response)
    hosts = {worker["host"] for worker in state["workers"] if worker["state"] == "ALIVE"}
    if os.environ["SPARK_MASTER"] != f"spark://{master}:7077" or len(hosts) != 3 or master in hosts:
        raise ValueError("Expected a remote Spark master with three live workers")
    if state.get("activeapps"):
        raise ValueError("Another Spark application is active")

    trial_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    folder = RESULTS / "trials" / trial_id
    folder.mkdir(parents=True)
    events = SHARED / "events" / trial_id
    events.mkdir()
    # All three hosts stay registered. Each two-core executor occupies a whole
    # worker, so the application core cap determines actual participating hosts.
    partitioned = profile != "original"
    if replay:
        source = SHARED / "raw" / ("replay-split" if partitioned else "replay-original")
    else:
        source = SHARED / "raw" / ("split" if partitioned else SOURCE_NAME)
    writers = 2 * workers if profile == "split-jdbc" else 2
    submit = ("--conf spark.eventLog.enabled=true "
              f"--conf spark.eventLog.dir={events.as_uri()} "
              "--conf spark.eventLog.compress=false "
              "--conf spark.eventLog.rolling.enabled=false "
              "--conf spark.scheduler.minRegisteredResourcesRatio=1.0 pyspark-shell")
    env = os.environ | {"SPARK_CORES_MAX": str(2 * workers), "JDBC_PARTITIONS": str(writers),
        "SPARK_SHUFFLE_PARTITIONS": "8", "PYSPARK_SUBMIT_ARGS": submit}
    dataset = f"bench-{trial_id}"
    config = dict(trial_id=trial_id, order=index, workers=workers, profile=profile, repeat=repeat,
        warmup=warmup, replay=replay, source=str(source), source_sha256=SOURCE_SHA256,
        jdbc_partitions=writers if not replay else None, shuffle_partitions=8, allowed_hosts=sorted(hosts))
    (folder / "config.json").write_text(json.dumps(config, indent=2))
    command = [sys.executable, "-m", "benchmarks.run_scaling", "compute", str(source)] if replay else [
        sys.executable, "-m", "etl.run_pipeline", "--dataset", dataset, "--input", str(source)]
    previous = set(Path("results/pipeline").glob("*/run.json"))
    start = time.perf_counter()
    with (folder / "process.log").open("w", encoding="utf-8") as log:
        subprocess.run(command, env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
    wall = time.perf_counter() - start
    if replay:
        text = (folder / "process.log").read_text(encoding="utf-8")
        report = next(json.loads(line) for line in text.splitlines() if line.startswith('{"quality":'))
    else:
        (pipeline,) = set(Path("results/pipeline").glob("*/run.json")) - previous
        report = json.loads(pipeline.read_text())
    (folder / "pipeline.json").write_text(json.dumps(report, indent=2))
    proof = task_evidence(events)
    scan = scan_evidence(events)
    proof["scan"] = scan
    (folder / "worker_evidence.json").write_text(json.dumps(proof, indent=2))
    counts = report["quality"]
    multiplier = 4 if replay else 1
    if counts["input"] != EXPECTED_ROWS * multiplier or counts["accepted"] != EXPECTED_ACCEPTED * multiplier:
        raise ValueError(f"Unexpected row counts in {folder}")
    actual = set(proof["successful_tasks_by_host"])
    if len(actual) != workers or not actual <= hosts or proof["parse_errors"] or len(proof["app_ids"]) != 1:
        raise ValueError(f"Worker evidence differs from the requested topology in {folder}: {proof}")
    if scan["input_records"] != counts["input"]:
        raise ValueError(f"Unexpected scan row count in {folder}")
    row = config | dict(input_rows=counts["input"], accepted_rows=counts["accepted"],
        aggregate_rows=counts["aggregate_rows"], process_wall_seconds=wall,
        scan_tasks=scan["stage_tasks"], nonempty_scan_tasks=scan["input_tasks"],
        scan_peak=scan["input_task_peak"], scan_hosts=len(scan["input_tasks_by_host"]),
        confirmed_workers=len(actual), spark_start_seconds=None, parquet_write_seconds=None,
        jdbc_write_seconds=None, validation_publish_seconds=None, end_to_end_seconds=None) | report["timings"]
    table = RESULTS / "runs.csv"
    exists = table.exists()
    with table.open("a", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(row))
        if not exists:
            writer.writeheader()
        writer.writerow(row)
    print(json.dumps(row), flush=True)


def suite(replay, selected_round):
    cases = ([(2, "original"), (3, "split"), (3, "original"), (2, "split")] if replay else
             [(2, "original"), (3, "split"), (3, "original"), (2, "split-jdbc"),
              (1, "original"), (3, "split-jdbc"), (2, "split"), (1, "split")])
    table = RESULTS / "runs.csv"
    finished = set()
    if table.exists():
        with table.open(newline="", encoding="utf-8") as stream:
            finished = {(int(row["workers"]), row["profile"], int(row["repeat"]))
                        for row in csv.DictReader(stream)
                        if row["warmup"] == "False" and row["replay"] == str(replay)}
    # Use a mirrored middle block and rotate the final block for ordering effects.
    index = 0
    for repeat, block in enumerate((cases, cases[::-1], cases[2:] + cases[:2]), 1):
        for workers, profile in block:
            index += 1
            if (selected_round is None or repeat == selected_round) and (workers, profile, repeat) not in finished:
                trial(index, workers, profile, repeat, False, replay)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("prepare").add_argument("source", type=Path)
    commands.add_parser("compute").add_argument("source")
    run = commands.add_parser("trial")
    run.add_argument("workers", type=int, choices=(1, 2, 3))
    run.add_argument("profile", choices=PROFILES)
    run.add_argument("--repeat", type=int, default=0)
    run.add_argument("--warmup", action="store_true")
    run.add_argument("--replay", action="store_true")
    matrix = commands.add_parser("suite")
    matrix.add_argument("--replay", action="store_true")
    matrix.add_argument("--round", type=int, choices=(1, 2, 3))
    args = parser.parse_args()
    if args.command == "prepare":
        prepare(args.source)
    elif args.command == "compute":
        compute(args.source)
    elif args.command == "trial":
        trial(0, args.workers, args.profile, args.repeat, args.warmup, args.replay)
    else:
        suite(args.replay, args.round)


if __name__ == "__main__":
    main()
