"""Turn the cluster measurements into a table and a figure.

Usage: python -m benchmarks.report --results /shared/bench/results.jsonl --output docs/cluster
"""

import argparse
import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

BLUE, ORANGE, GREY = "#257de0", "#f47230", "#666666"


def load(path):
    with open(path, encoding="utf-8") as f:
        return pd.DataFrame([json.loads(line) for line in f])


def comparisons(rows):
    """One line per optimisation: median before, median after, how many times faster."""
    table = []
    for case, group in rows[~rows["case"].str.startswith("scaling")].groupby("case", sort=True):
        before = group[group["variant"].str.startswith("before")].iloc[-1]
        after = group[group["variant"].str.startswith("after")].iloc[-1]
        table.append({
            "case": case,
            "before": before["variant"].split(": ", 1)[1],
            "before_seconds": before["median_seconds"],
            "after": after["variant"].split(": ", 1)[1],
            "after_seconds": after["median_seconds"],
            "speedup": round(before["median_seconds"] / after["median_seconds"], 2),
        })
    return pd.DataFrame(table)


def diagnoses(rows):
    chosen = rows[rows["variant"].str.startswith("diagnosis")]
    return pd.DataFrame({
        "case": chosen["case"],
        "measured": chosen["variant"].str.split(": ", n=1).str[1],
        "seconds": chosen["median_seconds"],
    })


def scaling(rows):
    chosen = rows[rows["case"].str.startswith("scaling")].sort_values("executors")
    table = chosen[["executors", "median_seconds"]].reset_index(drop=True)
    table["fastest"] = chosen["seconds"].map(min).to_list()
    table["slowest"] = chosen["seconds"].map(max).to_list()
    table["speedup"] = (table["median_seconds"].iloc[0] / table["median_seconds"]).round(2)
    return table


def markdown(frame):
    lines = ["| " + " | ".join(frame.columns) + " |", "|" + "---|" * len(frame.columns)]
    lines += ["| " + " | ".join(str(v) for v in row) + " |" for row in frame.itertuples(index=False)]
    return "\n".join(lines)


def figure(compared, scaled, path):
    fig, (left, right) = plt.subplots(1, 2, figsize=(14, 5), gridspec_kw={"width_ratios": [2, 1]})
    names = [c.split(" ", 1)[1] for c in compared["case"]]
    at = range(len(names))
    for offset, column, colour, label in ((-0.2, "before_seconds", ORANGE, "Before"), (0.2, "after_seconds", BLUE, "After")):
        bars = left.barh([i + offset for i in at], compared[column], height=0.4, color=colour, label=label)
        left.bar_label(bars, fmt="%.1f s", padding=3, color=GREY, fontsize=8)
    left.set_yticks(list(at), names)
    left.invert_yaxis()
    left.set_title("Each optimisation, median of the timed runs", loc="left", fontweight="bold")
    left.set_xlabel("Seconds")
    left.margins(x=0.12)
    left.legend(frameon=False)

    bars = right.bar(scaled["executors"].astype(str), scaled["median_seconds"], color=BLUE, width=0.6)
    right.bar_label(bars, fmt="%.1f s", padding=3, color=GREY, fontsize=8)
    right.set_title("Daily view over the whole history", loc="left", fontweight="bold")
    right.set_xlabel("Executors (2 cores each)")
    right.set_ylabel("Seconds")
    for ax in (left, right):
        ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(path, dpi=160)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description="Tables and figure of the cluster measurements")
    parser.add_argument("--results", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    os.makedirs(args.output, exist_ok=True)

    rows = load(args.results)
    compared, scaled, explained = comparisons(rows), scaling(rows), diagnoses(rows)
    explained.to_csv(os.path.join(args.output, "benchmark_diagnosis.csv"), index=False)
    rows.to_csv(os.path.join(args.output, "benchmark_runs.csv"), index=False)
    compared.to_csv(os.path.join(args.output, "benchmark_comparisons.csv"), index=False)
    scaled.to_csv(os.path.join(args.output, "benchmark_scaling.csv"), index=False)
    figure(compared, scaled, os.path.join(args.output, "benchmarks.png"))
    print(markdown(compared))
    print()
    print(markdown(scaled))
    print()
    print(markdown(explained))


if __name__ == "__main__":
    main()
