import argparse
import json
import hashlib
from pathlib import Path
from taxi.settings import ROOT
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def render(folder):
    folder = Path(folder)
    figures = folder / "figures"
    figures.mkdir(exist_ok=True)
    q = pd.read_csv(folder / "query_runs.csv")
    qsum = q.groupby(["scope","zones","implementation"]).elapsed_ms.agg(
        p50_ms="median",p95_ms=lambda s:s.quantile(.95),repeats="count").reset_index()
    plt.rcParams.update({"font.size":11,"figure.dpi":150,"axes.spines.top":False,"axes.spines.right":False})
    plot = qsum[qsum.zones=="all_zones"].pivot(index="scope",columns="implementation",values="p50_ms").reindex(["day_hour","day","all"])
    ax = plot.plot.bar(color=["#2674a6","#e79442"],rot=0,figsize=(8,4.8))
    ax.set_yscale("log")
    ax.set(xlabel="Query window (same sample)",ylabel="Median latency (ms; logarithmic scale)",title="Detail GROUP BY vs hourly pre-aggregation")
    ax.set_xticklabels(["One day, 12–13h","One day","Whole sample"])
    ax.figure.tight_layout(); ax.figure.savefig(figures / "query_latency.png"); plt.close(ax.figure)
    if (folder / "etl_runs.csv").exists():
        e = pd.read_csv(folder / "etl_runs.csv")
        summary = e.groupby("input_rows").clean_aggregate_seconds.agg(["median","min","max"]).reset_index()
        fig,ax = plt.subplots(figsize=(8,4.8))
        ax.errorbar(summary.input_rows,summary["median"],yerr=[summary["median"]-summary["min"],summary["max"]-summary["median"]],fmt="o-",capsize=5,color="#2674a6")
        ax.set(xlabel="Actual sampled input rows",ylabel="Clean + aggregate time (s)",title="Spark batch processing (input I/O included)")
        ax.set_ylim(bottom=0)
        fig.tight_layout(); fig.savefig(figures / "etl_scaling.png"); plt.close(fig)
    config = json.loads((folder / "config.json").read_text()) if (folder / "config.json").exists() else {}
    description = "Warm database measurements; no Streamlit cache. Counts and sums reconciled before timing. SQL latency measures database query optimization; Spark worker scaling is evaluated separately."
    if (folder / "etl_runs.csv").exists():
        description += " Nested hash samples are materialized before ETL timing; each scale reads its own files. Clean + aggregate includes input I/O and quality checks; startup, Parquet output, JDBC write and publish are recorded separately."
    if config.get("environment", {}).get("spark_master", "").startswith("local"):
        description += " Single-machine local mode is not a cluster scaling result."
    report = dict(description=description,environment=config,query_summary=qsum.to_dict("records"),
                  figure_source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    (folder / "summary.json").write_text(json.dumps(report,indent=2),encoding="utf-8")
    (folder / "summary.md").write_text(description+"\n\n"+qsum.to_string(index=False)+"\n",encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(); parser.add_argument("folder")
    render(parser.parse_args().folder)
