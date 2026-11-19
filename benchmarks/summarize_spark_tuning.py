"""Validate, summarize and plot the Spark parameter experiments."""

import argparse
import ast
import csv
import json
import math
import statistics
from collections import defaultdict
from pathlib import Path

from benchmarks.run_spark_tuning import BASE, LAYOUTS, PROFILES, choose, read_rows

SCREEN_METRICS = (
    "compute_seconds", "classify_seconds", "materialize_seconds", "aggregate_seconds",
    "scan_tasks", "peak_scan_tasks_100ms", "total_tasks", "aggregate_shuffle_read_tasks",
    "shuffle_read_bytes", "shuffle_write_bytes", "executor_run_ms", "gc_ms", "disk_spill_bytes",
)
PIPELINE_METRICS = (
    "clean_aggregate_seconds", "end_to_end_seconds", "wall_seconds", "spark_start_seconds",
    "parquet_write_seconds", "jdbc_write_seconds", "validation_publish_seconds",
    "scan_tasks", "peak_scan_tasks_100ms", "total_tasks", "shuffle_read_bytes", "disk_spill_bytes",
)
LAYOUT_CASES = {(2, "2c-2g"), (3, "2c-2g"), (3, "1c-1g")}


def collect(rows, keys, metrics, expected, partial=False):
    groups = defaultdict(list)
    for row in rows:
        key = tuple(int(row[field]) if field == "workers" else row[field] for field in keys)
        if key not in expected:
            raise ValueError(f"Unexpected experiment cell {key}")
        groups[key].append(row)
    if not partial and set(groups) != expected:
        raise ValueError(f"Missing experiment cells: {expected - set(groups)}")
    summary = []
    for key, runs in sorted(groups.items()):
        repeats = {int(row["repeat"]) for row in runs}
        if len(repeats) != len(runs) or (not partial and repeats != {1, 2, 3}):
            raise ValueError(f"Invalid repetitions for {key}")
        measurements = {}
        for field in metrics:
            values = [float(r[field]) for r in runs]
            measurements[field] = dict(median=statistics.median(values), min=min(values), max=max(values))
        summary.append(dict(zip(keys, key)) | {"n": len(runs), "metrics": measurements})
    return summary


def validate_screen(rows):
    reference = {}
    trials = set()
    for row in rows:
        trial, workload = row["trial"], row["workload"]
        if trial in trials:
            raise ValueError(f"Duplicate trial {trial}")
        trials.add(trial)
        workers = int(row["workers"])
        hosts = ast.literal_eval(row["host_tasks"])
        executors = ast.literal_eval(row["executors"])
        cores, _ = LAYOUTS[row["layout"]]
        if len(hosts) != workers or len(executors) != workers * 2 // cores:
            raise ValueError(f"Invalid execution layout in {trial}")
        if any(actual_cores != cores for _, actual_cores in executors.values()):
            raise ValueError(f"Unexpected executor cores in {trial}")
        if set(hosts) != {host for host, _ in executors.values()}:
            raise ValueError(f"Executor/task host discrepancy in {trial}")
        if int(row["peak_scan_tasks_100ms"]) > workers * 2:
            raise ValueError(f"Invalid scan parallelism in {trial}")
        config = ast.literal_eval(row["config"])
        if config != BASE | PROFILES[row["profile"]]:
            raise ValueError(f"Config does not match {trial}")
        exact = (int(row["input_rows"]), int(row["accepted"]), int(row["groups"]), ast.literal_eval(row["reasons"]))
        sums = tuple(float(row[field]) for field in ("distance_sum", "fare_sum"))
        expected_exact, expected_sums = reference.setdefault(workload, (exact, sums))
        if exact != expected_exact or any(not math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-6)
                                          for a, b in zip(sums, expected_sums)):
            raise ValueError(f"Aggregate reconciliation failed in {trial}")
    if set(reference) == {"1x", "4x"}:
        single, single_sums = reference["1x"]
        large, large_sums = reference["4x"]
        if any(large[3].get(reason) != 4 * count for reason, count in single[3].items()):
            raise ValueError("Fourfold replay did not preserve classification totals")
        if any(not math.isclose(4 * a, b, rel_tol=1e-9) for a, b in zip(single_sums, large_sums)):
            raise ValueError("Fourfold replay did not preserve aggregate totals")


def validate_pipeline(folder, rows):
    reference = None
    for row in rows:
        trial = row["trial"]
        report = json.loads((folder / "pipeline-trials" / trial / "pipeline.json").read_text())
        reference = reference or report["quality"]
        workers = int(row["workers"])
        if report["status"] != "success" or report["quality"] != reference:
            raise ValueError(f"Invalid published result in {trial}")
        if int(row["jdbc_partitions"]) != 2 * workers or len(ast.literal_eval(row["host_tasks"])) != workers:
            raise ValueError(f"Invalid pipeline settings in {trial}")
        if ast.literal_eval(row["config"]) != BASE | PROFILES[row["profile"]]:
            raise ValueError(f"Invalid pipeline Spark config in {trial}")


def verify_event_configs(folder, events):
    """Cross-check declared settings with the JVM and SQL execution events."""
    screening = defaultdict(list)
    for file in ("pilot.csv", "screen.csv"):
        if (folder / file).exists():
            for row in read_rows(folder / file):
                screening[row["app"]].append(row)
    pipeline_file = folder / "pipeline.csv"
    pipeline = {row["trial"]: row for row in read_rows(pipeline_file)} if pipeline_file.exists() else {}
    verified = []
    for app, trials in (screening | {app: [row] for app, row in pipeline.items()}).items():
        root = events / app
        paths = [p for p in root.rglob("*") if p.is_file() and not p.name.startswith(".")]
        base, statements = None, defaultdict(list)
        for path in paths:
            with path.open(encoding="utf-8") as stream:
                for line in stream:
                    event = json.loads(line)
                    if event["Event"] == "SparkListenerEnvironmentUpdate":
                        base = event["Spark Properties"]
                    elif event["Event"].endswith("SparkListenerSQLExecutionStart") and event.get("jobGroupId"):
                        statements[event["jobGroupId"]].append(event.get("modifiedConfigs") or {})
        if base is None:
            raise ValueError(f"Missing Spark environment event for {app}")
        for row in trials:
            expected = {"spark.sql." + key: str(value) for key, value in ast.literal_eval(row["config"]).items()}
            cores, heap = LAYOUTS[row.get("layout", "2c-1g")]
            expected.update({"spark.cores.max": str(2 * int(row["workers"])),
                            "spark.executor.cores": str(cores), "spark.executor.memory": heap})
            if app in pipeline:
                scopes = [{}]
            else:
                scopes = statements[row["trial"] + "/classify"]
            if not scopes:
                raise ValueError(f"Missing Spark SQL execution event for {row['trial']}")
            for changes in scopes:
                effective = base | changes
                mismatch = {key: (value, effective.get(key)) for key, value in expected.items()
                            if effective.get(key) != value}
                if mismatch:
                    raise ValueError(f"Spark config mismatch in {row['trial']}: {mismatch}")
            verified.append(dict(trial=row["trial"], app=app, config=expected))
    return verified


def group_summary(folder, partial=False):
    rows = read_rows(folder / "screen.csv")
    validate_screen(rows)
    combinations = ({(w, "2c-1g", load, p) for w in (2, 3) for load in ("1x", "4x") for p in PROFILES}
                    | {(w, layout, load, "baseline") for w, layout in LAYOUT_CASES for load in ("1x", "4x")})
    screen = collect(rows, ("workers", "layout", "workload", "profile"), SCREEN_METRICS, combinations, partial)
    path = folder / "pipeline.csv"
    pipeline = []
    if path.exists() or not partial:
        published = read_rows(path)
        validate_pipeline(folder, published)
        selection = choose(rows)
        observed_selection = json.loads((folder / "selection.json").read_text())
        if observed_selection != json.loads(json.dumps(selection)):
            raise ValueError("Pipeline profiles do not match the recorded screening selection")
        selected = {(w, p) for w in (2, 3) for p in ("baseline", *(name for _, name in selection[w]))}
        pipeline = collect(published, ("workers", "profile"), PIPELINE_METRICS, selected, partial)
    return {"screen": screen, "pipeline": pipeline}


def median(group, key):
    return group["metrics"][key]["median"]


def plot_screen(out, groups):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np

    profiles = tuple(PROFILES)
    columns = [(load, w) for load in ("1x", "4x") for w in (2, 3)]
    grid = {(g["profile"], g["workload"], g["workers"]): median(g, "compute_seconds")
            for g in groups if g["layout"] == "2c-1g"}
    ratios = np.full((len(profiles), len(columns)), np.nan)
    for row, profile in enumerate(profiles):
        for col, (load, w) in enumerate(columns):
            if (profile, load, w) in grid and ("baseline", load, w) in grid:
                ratios[row, col] = 100 * (grid[profile, load, w] / grid["baseline", load, w] - 1)
    fig, ax = plt.subplots(figsize=(9, 8), dpi=170, layout="constrained")
    axis = ax.imshow(ratios, aspect="auto", cmap="RdYlGn_r", vmin=-30, vmax=30)
    ax.set_xticks(range(len(columns)), [f"{load} input\n{w} workers" for load, w in columns])
    ax.set_yticks(range(len(profiles)), profiles)
    for row, profile in enumerate(profiles):
        for col, (load, w) in enumerate(columns):
            if np.isfinite(ratios[row, col]):
                color = "white" if abs(ratios[row, col]) > 24 else "#18242a"
                ax.text(col, row, f"{grid[profile, load, w]:.2f} s", ha="center", va="center", color=color)
    fig.colorbar(axis, ax=ax, shrink=.7, label="Time change vs. baseline (%)")
    ax.set_title("Spark parameter screening\nMedian clean + aggregate time in a warm application", pad=15)
    fig.savefig(out, facecolor="white")
    plt.close(fig)


def plot_pipeline(out, groups):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8), dpi=170, layout="constrained", sharey=True)
    for ax, workers in zip(axes, (2, 3)):
        cases = sorted([g for g in groups if g["workers"] == workers],
                       key=lambda g: (g["profile"] != "baseline", median(g, "end_to_end_seconds")))
        for idx, group in enumerate(cases):
            for offset, key, label, color in (
                    (-.16, "clean_aggregate_seconds", "Spark clean + aggregate", "#1c7c7d"),
                    (.16, "end_to_end_seconds", "Through database publish", "#38546c")):
                metric = group["metrics"][key]
                y = metric["median"]
                ax.bar(idx + offset, y, width=.27, color=color, label=label if idx == 0 else None)
                ax.errorbar(idx + offset, y, yerr=[[y - metric["min"]], [metric["max"] - y]],
                            color="#172833", fmt="none", capsize=3)
                ax.annotate(f"{y:.1f}", (idx + offset, y), xytext=(0, 7), textcoords="offset points",
                            ha="center", fontsize=9)
        ax.set_xticks(range(len(cases)), [g["profile"] for g in cases], fontsize=9)
        ax.set(title=f"{workers} workers", ylabel="Median time (s)")
        ax.grid(axis="y", alpha=.2)
        ax.set_axisbelow(True)
        ax.spines[["top", "right"]].set_visible(False)
    maximum = max(g["metrics"]["end_to_end_seconds"]["max"] for g in groups)
    axes[0].set_ylim(0, maximum * 1.16)
    axes[0].legend(loc="upper right", frameon=False, fontsize=8)
    fig.suptitle("Fresh Spark applications · 3 trials each · min–max bars", fontweight="bold")
    fig.savefig(out, facecolor="white")
    plt.close(fig)


def write_summary_table(folder, summary):
    keys = ("workload", "workers", "layout", "profile", "n", *SCREEN_METRICS)
    with (folder / "screen-medians.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=keys)
        writer.writeheader()
        for row in summary["screen"]:
            writer.writerow({key: row[key] if key in row else median(row, key) for key in keys})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--partial", action="store_true")
    parser.add_argument("--events", type=Path, help="Verify recorded settings against raw Spark events")
    args = parser.parse_args()
    summary = group_summary(args.folder, args.partial)
    (args.folder / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    write_summary_table(args.folder, summary)
    plot_screen(args.folder / "spark-parameters.png", summary["screen"])
    if summary["pipeline"]:
        plot_pipeline(args.folder / "spark-pipeline.png", summary["pipeline"])
    if args.events:
        checked = verify_event_configs(args.folder, args.events)
        (args.folder / "verified-configs.json").write_text(json.dumps(checked, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
