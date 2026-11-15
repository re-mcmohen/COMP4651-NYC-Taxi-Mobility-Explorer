"""Collect a real EC2 trial and successful task hosts; never invent measurements.

Run inside the cloud ETL container. See docs/AWS_ACADEMY_EXPERIMENT_GUIDE.md.
"""
import argparse
import csv
import hashlib
import json
import os
import platform
import statistics
import subprocess
import sys
import time
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path


def task_evidence(folder):
    """Read plain JSON Spark event logs, including logs nested in a v2 directory."""
    hosts, executors = Counter(), Counter()
    app_ids, parse_errors = set(), []
    for file in sorted(Path(folder).rglob("*")):
        if not file.is_file() or file.name.startswith("."):
            continue
        try:
            with file.open(encoding="utf-8") as stream:
                for line_number, line in enumerate(stream, 1):
                    if not line.strip():
                        continue
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError:
                        parse_errors.append(f"{file.name}:{line_number}")
                        continue
                    if event.get("Event") == "SparkListenerApplicationStart":
                        app_ids.add(event.get("App ID", "unknown"))
                    if event.get("Event") != "SparkListenerTaskEnd":
                        continue
                    info = event.get("Task Info", {})
                    if event.get("Task End Reason", {}).get("Reason") != "Success":
                        continue
                    if info.get("Executor ID") == "driver":
                        continue
                    hosts[info.get("Host", "unknown")] += 1
                    executors[info.get("Executor ID", "unknown")] += 1
        except UnicodeDecodeError:
            parse_errors.append(f"{file.name}: not a plain UTF-8 event log")
    return dict(successful_tasks_by_host=dict(hosts), successful_tasks_by_executor=dict(executors),
                app_ids=sorted(app_ids), parse_errors=parse_errors)


def digest(file):
    h = hashlib.sha256()
    with Path(file).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def run_trial(args):
    from taxi.settings import ROOT
    master = os.environ["MASTER_PRIVATE_IP"]
    if os.getenv("SPARK_MASTER") != f"spark://{master}:7077":
        raise ValueError("Use the remote Spark master, not local mode")
    source = Path(os.environ["TAXI_INPUT_URI"])
    if not source.is_file():
        raise ValueError("Shared input is not visible on the driver")
    with urllib.request.urlopen(f"http://{master}:8080/json/", timeout=10) as response:
        master_state = json.load(response)
    alive = [worker for worker in master_state["workers"] if worker["state"] == "ALIVE"]
    expected_hosts = {worker["host"] for worker in alive}
    if len(alive) != args.workers or len(expected_hosts) != args.workers:
        raise ValueError(f"Expected {args.workers} separate live worker hosts; found {alive}")
    if any(worker["cores"] != 2 for worker in alive):
        raise ValueError("This experiment fixes each worker at 2 cores")
    if master in expected_hosts:
        raise ValueError("The control host must not run a worker in this experiment")
    if master_state.get("activeapps"):
        raise ValueError("Another Spark application is active; run measurements serially")

    trial_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    folder = ROOT / "results/cloud" / trial_id
    folder.mkdir(parents=True)
    events = ROOT / "data/shared/events" / trial_id
    events.mkdir(parents=True)
    environment = os.environ.copy()
    environment["SPARK_CORES_MAX"] = str(2 * args.workers)
    environment["PYSPARK_SUBMIT_ARGS"] = (
        "--conf spark.eventLog.enabled=true "
        f"--conf spark.eventLog.dir={events.as_uri()} "
        "--conf spark.eventLog.compress=false "
        "--conf spark.eventLog.rolling.enabled=false pyspark-shell"
    )
    safe_keys = ("SPARK_MASTER", "SPARK_DRIVER_HOST", "SPARK_DRIVER_MEMORY", "SPARK_CORES_MAX",
                 "SPARK_EXECUTOR_CORES", "SPARK_EXECUTOR_MEMORY", "SPARK_SHUFFLE_PARTITIONS",
                 "JDBC_PARTITIONS", "TAXI_INPUT_URI", "TAXI_OUTPUT_URI", "PYSPARK_SUBMIT_ARGS")
    configuration = dict(trial_id=trial_id, workers=args.workers, repeat=args.repeat,
        warmup=args.warmup, driver_os=platform.platform(), driver_python=sys.version,
        expected_hosts=sorted(expected_hosts), master_state=master_state,
        source_sha256=digest(source), environment={key: environment.get(key) for key in safe_keys},
        source_sha256_by_file={str(file.relative_to(ROOT)).replace("\\", "/"): digest(file)
            for directory in ("taxi", "etl", "benchmarks", "config")
            for file in sorted((ROOT / directory).rglob("*"))
            if file.is_file() and file.suffix in (".py", ".json")})
    (folder / "config.json").write_text(json.dumps(configuration, indent=2), encoding="utf-8")
    previous = set((ROOT / "results/pipeline").glob("*/run.json"))
    tick = time.perf_counter()
    with (folder / "process.log").open("w", encoding="utf-8") as log:
        completed = subprocess.run([sys.executable, "-m", "etl.run_pipeline", "--dataset",
            f"cloud-w{args.workers}-r{args.repeat}-{trial_id}"], cwd=ROOT, env=environment,
            stdout=log, stderr=subprocess.STDOUT)
    wall_seconds = time.perf_counter() - tick
    if completed.returncode:
        raise RuntimeError(f"ETL failed; inspect {folder / 'process.log'}")
    new_reports = set((ROOT / "results/pipeline").glob("*/run.json")) - previous
    if len(new_reports) != 1:
        raise RuntimeError("Could not identify exactly one successful pipeline report")
    report = json.loads(new_reports.pop().read_text(encoding="utf-8"))
    (folder / "pipeline.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    proof = task_evidence(events)
    actual_hosts = set(proof["successful_tasks_by_host"])
    verified = expected_hosts == actual_hosts and not proof["parse_errors"]
    proof.update(expected_hosts=sorted(expected_hosts), all_expected_hosts_executed_tasks=verified)
    (folder / "worker_evidence.json").write_text(json.dumps(proof, indent=2), encoding="utf-8")
    timings = report["timings"]
    row = dict(trial_id=trial_id, workers=args.workers, repeat=args.repeat, warmup=args.warmup,
        dataset_id=report["config"]["dataset_id"], source_sha256=configuration["source_sha256"],
        input_rows=report["quality"]["input"], clean_rows=report["quality"]["accepted"],
        clean_aggregate_seconds=timings["clean_aggregate_seconds"],
        end_to_end_seconds=timings["end_to_end_seconds"], process_wall_seconds=wall_seconds,
        jdbc_write_seconds=timings["jdbc_write_seconds"],
        rows_per_second=report["quality"]["input"] / timings["clean_aggregate_seconds"],
        verified_task_hosts=verified, source_mode="shared NFS; uncontrolled OS/network caches")
    table = ROOT / "results/cloud/cluster_runs.csv"
    exists = table.exists()
    with table.open("a", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(row))
        if not exists:
            writer.writeheader()
        writer.writerow(row)
    print(json.dumps(row, indent=2))
    print(json.dumps(proof, indent=2))
    if not verified:
        raise RuntimeError("ETL succeeded but task-host evidence needs review; do not claim distributed execution yet")


def summarize(folder):
    folder = Path(folder)
    with (folder / "cluster_runs.csv").open(newline="", encoding="utf-8") as stream:
        rows = [row for row in csv.DictReader(stream) if row["warmup"] == "False"]
    if not rows or any(row["verified_task_hosts"] != "True" for row in rows):
        raise ValueError("Use verified non-warmup trials only; review evidence before summarizing")
    if len({(r["source_sha256"], r["input_rows"], r["clean_rows"]) for r in rows}) != 1:
        raise ValueError("Inputs or accepted counts differ between trials")
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    summaries = []
    for workers in (1, 2):
        selected = [row for row in rows if int(row["workers"]) == workers]
        if len(selected) < 3 or len({row["repeat"] for row in selected}) != len(selected):
            raise ValueError("Need at least three uniquely numbered repetitions per worker count")
        summary = dict(workers=workers, repetitions=len(selected))
        for field in ("clean_aggregate_seconds", "end_to_end_seconds", "jdbc_write_seconds"):
            values = [float(row[field]) for row in selected]
            summary.update({field + "_median": statistics.median(values),
                            field + "_min": min(values), field + "_max": max(values)})
        summaries.append(summary)
    speedup = summaries[0]["clean_aggregate_seconds_median"] / summaries[1]["clean_aggregate_seconds_median"]
    result = dict(input_rows=int(rows[0]["input_rows"]), clean_rows=int(rows[0]["clean_rows"]),
        summary=summaries, compute_speedup_1_to_2=speedup, compute_parallel_efficiency=speedup / 2,
        note="Observed strong-scaling on this EC2/NFS topology; 2 to 4 executor cores. Not compared to Windows local results.")
    (folder / "summary.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    fig, axes = plt.subplots(1, 2, figsize=(10, 4.3), dpi=160)
    for ax, field, title in zip(axes, ("clean_aggregate_seconds", "end_to_end_seconds"),
                               ("Clean + aggregate (I/O included)", "Pipeline: startup through publish")):
        medians = [row[field + "_median"] for row in summaries]
        ax.bar(["1 worker / 2 cores", "2 workers / 4 cores"], medians, color=["#2674a6", "#e79442"])
        ax.errorbar([0, 1], medians,
            yerr=[[row[field + "_median"] - row[field + "_min"] for row in summaries],
                  [row[field + "_max"] - row[field + "_median"] for row in summaries]],
            fmt="none", color="black", capsize=5)
        ax.set(title=title, ylabel="Seconds (median; min-max, n >= 3)", ylim=(0, None))
    fig.suptitle(f"EC2 strong scaling: {result['input_rows']:,} identical input rows")
    fig.tight_layout()
    fig.savefig(folder / "cluster_scaling.png")
    plt.close(fig)
    print(json.dumps(result, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--workers", type=int, choices=(1, 2), required=True)
    run.add_argument("--repeat", type=int, required=True)
    run.add_argument("--warmup", action="store_true")
    summary = commands.add_parser("summarize")
    summary.add_argument("--folder", default="results/cloud")
    args = parser.parse_args()
    if args.command == "run":
        run_trial(args)
    else:
        summarize(args.folder)


if __name__ == "__main__":
    main()
