import pandas as pd
import matplotlib.pyplot as plt
from pathlib import Path

csv_path = Path("/Users/se.chernyshev/single_leader_replication/benchmarks/results_stable.csv")
out_dir = Path("/Users/se.chernyshev/single_leader_replication/benchmarks/plots")
out_dir.mkdir(parents=True, exist_ok=True)

df = pd.read_csv(csv_path)
df["k"] = df["k"].fillna(0)

agg = (
    df.groupby(["replicationMode", "rf", "k", "putRatio"], as_index=False)
      .agg(
          throughputOpsSec=("throughputOpsSec", "mean"),
          avgMs=("avgMs", "mean"),
          p95Ms=("p95Ms", "mean"),
          p99Ms=("p99Ms", "mean"),
          errorOps=("errorOps", "mean"),
      )
)

def save(name):
    plt.tight_layout()
    plt.savefig(out_dir / name, dpi=150)
    plt.close()

for ratio in (0.8, 0.2):
    sub = agg[(agg["rf"] == 3) & (agg["putRatio"] == ratio)].copy()
    sub["mode"] = sub["replicationMode"].replace({"SEMI_SYNC": "SEMI_SYNC(k=1)"})
    sub = sub.sort_values("throughputOpsSec", ascending=False)

    plt.figure(figsize=(7, 4))
    plt.bar(sub["mode"], sub["throughputOpsSec"])
    plt.title(f"Throughput by mode (RF=3, putRatio={ratio})")
    plt.ylabel("ops/sec")
    save(f"throughput_mode_rf3_pr{str(ratio).replace('.', '_')}.png")

sync = agg[agg["replicationMode"] == "SYNC"]
for metric, ylabel in (("throughputOpsSec", "ops/sec"), ("avgMs", "ms"), ("p95Ms", "ms")):
    plt.figure(figsize=(7, 4))
    for ratio, label in ((0.8, "putRatio=0.8"), (0.2, "putRatio=0.2")):
        sub = sync[sync["putRatio"] == ratio].sort_values("rf")
        plt.plot(sub["rf"], sub[metric], marker="o", label=label)
    plt.xticks([1, 2, 3])
    plt.xlabel("RF")
    plt.ylabel(ylabel)
    plt.title(f"SYNC: {metric} vs RF")
    plt.legend()
    save(f"sync_{metric.lower()}_vs_rf.png")

for metric in ("avgMs", "p95Ms", "p99Ms"):
    plt.figure(figsize=(7, 4))
    for ratio, label in ((0.8, "write-heavy"), (0.2, "read-heavy")):
        sub = agg[(agg["rf"] == 3) & (agg["putRatio"] == ratio)].copy()
        sub = sub.set_index("replicationMode").reindex(["ASYNC", "SEMI_SYNC", "SYNC"]).reset_index()
        plt.plot(sub["replicationMode"], sub[metric], marker="o", label=label)
    plt.title(f"{metric} by mode (RF=3)")
    plt.ylabel("ms")
    plt.legend()
    save(f"{metric.lower()}_mode_rf3.png")

plt.figure(figsize=(7, 4))
errs = agg.groupby("replicationMode", as_index=False)["errorOps"].mean()
plt.bar(errs["replicationMode"], errs["errorOps"])
plt.title("Average errorOps by mode")
plt.ylabel("errors")
save("errors_by_mode.png")

print(f"Saved plots to: {out_dir}")
