#!/usr/bin/env python3
import argparse
import csv
import math
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt


def mean(values):
    return sum(values) / len(values) if values else 0.0


def stddev(values):
    if len(values) < 2:
        return 0.0
    m = mean(values)
    var = sum((v - m) ** 2 for v in values) / (len(values) - 1)
    return math.sqrt(var)


def read_rows(path):
    rows = []
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            k_raw = row.get("k", "")
            rows.append(
                {
                    "replicationMode": row["replicationMode"],
                    "rf": int(row["rf"]),
                    "k": int(float(k_raw)) if k_raw not in ("", None) else None,
                    "putRatio": float(row["putRatio"]),
                    "throughputOpsSec": float(row["throughputOpsSec"]),
                    "avgMs": float(row["avgMs"]),
                    "p95Ms": float(row["p95Ms"]),
                    "p99Ms": float(row["p99Ms"]),
                    "errorOps": float(row["errorOps"]),
                }
            )
    return rows


def aggregate(rows):
    grouped = defaultdict(lambda: defaultdict(list))
    for row in rows:
        key = (row["replicationMode"], row["rf"], row["k"], row["putRatio"])
        grouped[key]["throughputOpsSec"].append(row["throughputOpsSec"])
        grouped[key]["avgMs"].append(row["avgMs"])
        grouped[key]["p95Ms"].append(row["p95Ms"])
        grouped[key]["p99Ms"].append(row["p99Ms"])
        grouped[key]["errorOps"].append(row["errorOps"])

    summary = {}
    for key, metrics in grouped.items():
        summary[key] = {
            "samples": len(metrics["throughputOpsSec"]),
            "throughput_mean": mean(metrics["throughputOpsSec"]),
            "throughput_std": stddev(metrics["throughputOpsSec"]),
            "avg_ms_mean": mean(metrics["avgMs"]),
            "avg_ms_std": stddev(metrics["avgMs"]),
            "p95_ms_mean": mean(metrics["p95Ms"]),
            "p95_ms_std": stddev(metrics["p95Ms"]),
            "p99_ms_mean": mean(metrics["p99Ms"]),
            "p99_ms_std": stddev(metrics["p99Ms"]),
            "error_ops_mean": mean(metrics["errorOps"]),
            "error_ops_std": stddev(metrics["errorOps"]),
        }
    return summary


def write_summary_csv(summary, path):
    headers = [
        "replicationMode",
        "rf",
        "k",
        "putRatio",
        "samples",
        "throughputMeanOpsSec",
        "throughputStdOpsSec",
        "avgMsMean",
        "avgMsStd",
        "p95MsMean",
        "p95MsStd",
        "p99MsMean",
        "p99MsStd",
        "errorOpsMean",
        "errorOpsStd",
    ]
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        for (mode, rf, k, put_ratio), stats in sorted(summary.items()):
            writer.writerow(
                [
                    mode,
                    rf,
                    "" if k is None else k,
                    put_ratio,
                    stats["samples"],
                    round(stats["throughput_mean"], 6),
                    round(stats["throughput_std"], 6),
                    round(stats["avg_ms_mean"], 6),
                    round(stats["avg_ms_std"], 6),
                    round(stats["p95_ms_mean"], 6),
                    round(stats["p95_ms_std"], 6),
                    round(stats["p99_ms_mean"], 6),
                    round(stats["p99_ms_std"], 6),
                    round(stats["error_ops_mean"], 6),
                    round(stats["error_ops_std"], 6),
                ]
            )


def pick(summary, mode, rf, put_ratio):
    candidates = [
        (key, stats)
        for key, stats in summary.items()
        if key[0] == mode and key[1] == rf and abs(key[3] - put_ratio) < 1e-9
    ]
    if not candidates:
        return None
    candidates.sort(key=lambda item: (item[0][2] is None, item[0][2]))
    return candidates[0][1]


def save_plot(path):
    plt.tight_layout()
    plt.savefig(path, dpi=150)
    plt.close()


def plot_sync_vs_rf(summary, out_dir, metric_mean, metric_std, ylabel, filename):
    plt.figure(figsize=(7, 4))
    for put_ratio, label in ((0.8, "putRatio=0.8"), (0.2, "putRatio=0.2")):
        xs, ys, yerrs = [], [], []
        for rf in (1, 2, 3):
            stats = pick(summary, "SYNC", rf, put_ratio)
            if stats is None:
                continue
            xs.append(rf)
            ys.append(stats[metric_mean])
            yerrs.append(stats[metric_std])
        plt.errorbar(xs, ys, yerr=yerrs, marker="o", capsize=4, label=label)

    plt.xticks([1, 2, 3])
    plt.xlabel("RF")
    plt.ylabel(ylabel)
    plt.title(f"SYNC: {ylabel} vs RF (mean +/- std)")
    plt.legend()
    save_plot(out_dir / filename)


def plot_mode_throughput_rf3(summary, out_dir, put_ratio, filename):
    modes = ("ASYNC", "SEMI_SYNC", "SYNC")
    labels = ("ASYNC", "SEMI_SYNC(k=1)", "SYNC")
    values, errors = [], []
    for mode in modes:
        stats = pick(summary, mode, 3, put_ratio)
        values.append(0.0 if stats is None else stats["throughput_mean"])
        errors.append(0.0 if stats is None else stats["throughput_std"])

    plt.figure(figsize=(7, 4))
    plt.bar(labels, values, yerr=errors, capsize=6)
    plt.ylabel("ops/sec")
    plt.title(f"Throughput by mode at RF=3, putRatio={put_ratio} (mean +/- std)")
    save_plot(out_dir / filename)


def plot_mode_latency_rf3(summary, out_dir, metric_mean, metric_std, ylabel, filename):
    modes = ("ASYNC", "SEMI_SYNC", "SYNC")
    plt.figure(figsize=(7, 4))
    for put_ratio, label in ((0.8, "write-heavy"), (0.2, "read-heavy")):
        ys, yerrs = [], []
        for mode in modes:
            stats = pick(summary, mode, 3, put_ratio)
            ys.append(0.0 if stats is None else stats[metric_mean])
            yerrs.append(0.0 if stats is None else stats[metric_std])
        plt.errorbar(modes, ys, yerr=yerrs, marker="o", capsize=4, label=label)

    plt.ylabel(ylabel)
    plt.title(f"{ylabel} by mode at RF=3 (mean +/- std)")
    plt.legend()
    save_plot(out_dir / filename)


def plot_errors_by_mode(summary, out_dir, filename):
    mode_values = defaultdict(list)
    for (mode, _rf, _k, _put_ratio), stats in summary.items():
        mode_values[mode].append(stats["error_ops_mean"])

    modes = sorted(mode_values.keys())
    means = [mean(mode_values[m]) for m in modes]

    plt.figure(figsize=(7, 4))
    plt.bar(modes, means)
    plt.ylabel("errorOps (mean)")
    plt.title("Average errorOps by mode")
    save_plot(out_dir / filename)


def main():
    parser = argparse.ArgumentParser(description="Build averaged benchmark plots")
    parser.add_argument(
        "--input",
        default="/Users/se.chernyshev/single_leader_replication/benchmarks/results_averaged_raw.csv",
        help="Raw benchmark CSV path",
    )
    parser.add_argument(
        "--summary",
        default="/Users/se.chernyshev/single_leader_replication/benchmarks/results_averaged_summary.csv",
        help="Summary CSV output path",
    )
    parser.add_argument(
        "--out-dir",
        default="/Users/se.chernyshev/single_leader_replication/benchmarks/plots_avg",
        help="Directory for generated plots",
    )
    args = parser.parse_args()

    input_path = Path(args.input)
    summary_path = Path(args.summary)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    rows = read_rows(input_path)
    if not rows:
        raise SystemExit(f"No rows in input CSV: {input_path}")

    summary = aggregate(rows)
    write_summary_csv(summary, summary_path)

    plot_mode_throughput_rf3(summary, out_dir, 0.8, "throughput_mode_rf3_pr0_8_avg.png")
    plot_mode_throughput_rf3(summary, out_dir, 0.2, "throughput_mode_rf3_pr0_2_avg.png")

    plot_sync_vs_rf(
        summary,
        out_dir,
        "throughput_mean",
        "throughput_std",
        "throughput ops/sec",
        "sync_throughput_vs_rf_avg.png",
    )
    plot_sync_vs_rf(summary, out_dir, "avg_ms_mean", "avg_ms_std", "avgMs", "sync_avgms_vs_rf_avg.png")
    plot_sync_vs_rf(summary, out_dir, "p95_ms_mean", "p95_ms_std", "p95Ms", "sync_p95ms_vs_rf_avg.png")

    plot_mode_latency_rf3(summary, out_dir, "avg_ms_mean", "avg_ms_std", "avgMs", "avgms_mode_rf3_avg.png")
    plot_mode_latency_rf3(summary, out_dir, "p95_ms_mean", "p95_ms_std", "p95Ms", "p95ms_mode_rf3_avg.png")
    plot_mode_latency_rf3(summary, out_dir, "p99_ms_mean", "p99_ms_std", "p99Ms", "p99ms_mode_rf3_avg.png")

    plot_errors_by_mode(summary, out_dir, "errors_by_mode_avg.png")

    print(f"Input CSV: {input_path}")
    print(f"Summary CSV: {summary_path}")
    print(f"Plots dir: {out_dir}")


if __name__ == "__main__":
    main()
