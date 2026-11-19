"""Summarize verified scaling trials and render a report-ready chart."""

import argparse
import csv
import json
import math
import statistics
from collections import defaultdict
from pathlib import Path


METRICS = (
    "clean_aggregate_seconds", "end_to_end_seconds", "process_wall_seconds",
    "spark_start_seconds", "parquet_write_seconds", "jdbc_write_seconds",
    "validation_publish_seconds", "nonempty_scan_tasks", "scan_peak_100ms", "scan_hosts",
)
PROFILES = {
    "original": ("Original Parquet", "#38536c", "o"),
    "split": ("24 Snappy Parquet files", "#00837f", "s"),
    "split-jdbc": ("24 files + 4/6 JDBC writers", "#bc5d24", "D"),
}


def sustained_scan_peak(tasks):
    """Ignore brief overlaps between task completion and dispatch timestamps."""
    points = []
    for task in tasks:
        if task["records"] and task["finish"] - task["launch"] > 100:
            points.append((task["launch"], 1))
            points.append((task["finish"] - 100, -1))
    current = peak = 0
    for _, change in sorted(points):
        current += change
        peak = max(peak, current)
    return peak


def summarize(folder, partial=False):
    with (folder / "runs.csv").open(newline="", encoding="utf-8") as stream:
        rows = [row for row in csv.DictReader(stream) if row["warmup"] == "False"]
    grouped = defaultdict(list)
    replay_reference = None
    month_reasons = None
    source_identity = set()
    for row in rows:
        replay = row["replay"] == "True"
        scope = "replay" if replay else "full_month"
        workers = int(row["workers"])
        trial = folder / "trials" / row["trial_id"]
        proof = json.loads((trial / "worker_evidence.json").read_text())
        report = json.loads((trial / "pipeline.json").read_text())
        if len(proof["successful_tasks_by_host"]) != workers or proof["parse_errors"]:
            raise ValueError(f"Invalid worker evidence for {trial.name}")
        row["scan_peak_100ms"] = sustained_scan_peak(proof["scan"]["tasks"])
        quality = report["quality"]
        source_identity.add((row["source_sha256"], quality["input"] // (4 if replay else 1),
                             quality["accepted"] // (4 if replay else 1), quality["aggregate_rows"]))
        if replay:
            replay_reference = replay_reference or quality
            for measure in ("distance_sum", "fare_sum"):
                if not math.isclose(quality[measure], replay_reference[measure], rel_tol=1e-9, abs_tol=1e-6):
                    raise ValueError(f"Replay {measure} mismatch")
            if quality["reasons"] != replay_reference["reasons"] or quality["trip_count"] != quality["accepted"]:
                raise ValueError("Replay counts differ")
        else:
            if report["status"] != "success":
                raise ValueError("A measured pipeline did not publish successfully")
            reasons = {key: value for key, value in quality.items() if key != "aggregate_rows"}
            month_reasons = month_reasons or reasons
            if reasons != month_reasons:
                raise ValueError("Full-month quality counts differ")
        grouped[scope, workers, row["profile"]].append(row)
    if len(source_identity) != 1:
        raise ValueError("The input identity or expected data shape differed between trials")
    if replay_reference and month_reasons:
        expected_replay_reasons = {label: 4 * count for label, count in month_reasons.items()
                                   if label not in ("input", "rejected")}
        if replay_reference["reasons"] != expected_replay_reasons:
            raise ValueError("Replay did not preserve the per-reason row counts")
    expected = ({("full_month", workers, name) for workers in (1, 2, 3) for name in PROFILES
                 if workers > 1 or name != "split-jdbc"} |
                {("replay", workers, name) for workers in (2, 3) for name in ("original", "split")})
    if not partial and grouped.keys() != expected:
        raise ValueError(f"Unexpected or missing trial groups: {expected ^ grouped.keys()}")
    summaries = []
    for (scope, workers, profile), runs in sorted(grouped.items()):
        repetitions = {int(row["repeat"]) for row in runs}
        if len(repetitions) != len(runs) or (not partial and repetitions != {1, 2, 3}):
            raise ValueError(f"Incomplete repetitions for {scope}, {workers}, {profile}")
        timing = {}
        for metric in METRICS:
            values = [float(row[metric]) for row in runs if row[metric]]
            if values:
                timing[metric] = dict(median=statistics.median(values), min=min(values), max=max(values))
        input_rows = int(runs[0]["input_rows"])
        summaries.append(dict(scope=scope, workers=workers, profile=profile, repetitions=len(runs),
            input_rows=input_rows, accepted_rows=int(runs[0]["accepted_rows"]),
            clean_rows_per_second=input_rows / timing["clean_aggregate_seconds"]["median"],
            pipeline_rows_per_second=(input_rows / timing["end_to_end_seconds"]["median"]
                                     if "end_to_end_seconds" in timing else None),
            metrics=timing))
    return summaries


def compare_published(folder):
    from taxi.db import connect

    with (folder / "runs.csv").open(newline="", encoding="utf-8") as stream:
        trials = [row for row in csv.DictReader(stream) if row["warmup"] == "False" and row["replay"] == "False"]
    reference = next(row for row in trials if row["workers"] == "2" and row["profile"] == "original")
    ref_id = f"bench-{reference['trial_id']}"
    sql = """
        WITH a AS (SELECT * FROM zone_hourly_stats WHERE dataset_id = %s),
             b AS (SELECT * FROM zone_hourly_stats WHERE dataset_id = %s)
        SELECT count(*) AS groups_matched,
               count(*) FILTER (WHERE a.trip_count IS DISTINCT FROM b.trip_count
                   OR abs(a.distance_sum - b.distance_sum) > 1e-6 + 1e-9 * abs(a.distance_sum)
                   OR abs(a.fare_sum - b.fare_sum) > 1e-6 + 1e-9 * abs(a.fare_sum)) AS discrepancies
        FROM a FULL JOIN b USING (pickup_date, pickup_hour, pickup_zone_id)
    """
    checks = []
    with connect() as connection:
        for trial in trials:
            candidate = f"bench-{trial['trial_id']}"
            result = connection.execute(sql, (ref_id, candidate)).fetchone()
            if result["groups_matched"] != int(trial["aggregate_rows"]) or result["discrepancies"]:
                raise ValueError(f"Published aggregates differ for {candidate}: {result}")
            checks.append(dict(dataset_id=candidate, **result))
    (folder / "published_checks.json").write_text(
        json.dumps(dict(reference=ref_id, checks=checks), indent=2), encoding="utf-8")


def plot(out, summaries):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False})
    fig, axes = plt.subplots(1, 3, figsize=(12.8, 4.3), dpi=180)
    panels = (
        ("full_month", "clean_aggregate_seconds", "Single month\nClean + aggregate"),
        ("full_month", "end_to_end_seconds", "Single month\nStartup through database publish"),
        ("replay", "clean_aggregate_seconds", "4× replay workload\nClean + aggregate"),
    )
    for ax, (scope, field, title) in zip(axes, panels):
        maximum = 0
        for name, (label, color, marker) in PROFILES.items():
            groups = [s for s in summaries if s["scope"] == scope and s["profile"] == name
                      and field in s["metrics"]]
            if not groups or (field == "clean_aggregate_seconds" and name == "split-jdbc"):
                continue
            values = [s["metrics"][field] for s in groups]
            maximum = max(maximum, *(v["max"] for v in values))
            ax.errorbar([s["workers"] for s in groups], [v["median"] for v in values],
                yerr=[[v["median"] - v["min"] for v in values], [v["max"] - v["median"] for v in values]],
                color=color, label=label, marker=marker, linewidth=1.8, capsize=4)
        ticks = [2, 3] if scope == "replay" else [1, 2, 3]
        ax.set(title=title, xlabel="Participating Spark workers", ylabel="Time (s)",
            xlim=(ticks[0] - .18, ticks[-1] + .18), ylim=(0, maximum * 1.13 or 1))
        ax.set_xticks(ticks)
        ax.grid(axis="y", alpha=.20)
        ax.set_axisbelow(True)
    handles, labels = axes[1].get_legend_handles_labels()
    if handles:
        fig.legend(handles, labels, loc="lower center", ncol=3, frameon=False, bbox_to_anchor=(.5, .035))
    fig.suptitle("Spark scaling on EC2", fontsize=16, fontweight="bold")
    fig.text(.5, .012, "Median with min–max bars. Two executor cores per worker.", ha="center", fontsize=9)
    fig.tight_layout(rect=(0, .15, 1, .93), w_pad=2)
    fig.savefig(out, facecolor="white")
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--partial", action="store_true")
    parser.add_argument("--check-postgres", action="store_true")
    args = parser.parse_args()
    summaries = summarize(args.folder, args.partial)
    (args.folder / "summary.json").write_text(json.dumps(summaries, indent=2), encoding="utf-8")
    plot(args.folder / "scaling.png", summaries)
    if args.check_postgres:
        compare_published(args.folder)


if __name__ == "__main__":
    main()
