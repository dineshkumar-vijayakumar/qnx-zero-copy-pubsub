"""Turn the benchmark console output into the summary table used by the figures.

Usage (from the repository root):
    python3 scripts/summarize.py logs/bench_v21_console.txt

Writes data/bench_v21_5repeats.csv (one row per configuration and repeat) and
data/bench_v21_summary.csv (median of the per-repeat medians, with min/max
across repeats used as error bars).
"""
import sys, io, pandas as pd

src = sys.argv[1] if len(sys.argv) > 1 else "logs/bench_v21_console.txt"
rows = [l[4:] for l in open(src, encoding="utf-8", errors="ignore") if l.startswith("CSV,")]
df = pd.read_csv(io.StringIO("".join(rows)))
df.to_csv("data/bench_v21_5repeats.csv", index=False)
g = df.groupby(["exp", "transport", "payload_B", "subs", "prio", "stress"])
agg = g.agg(p50_med=("p50_us", "median"), p50_min=("p50_us", "min"), p50_max=("p50_us", "max"),
            p99_med=("p99_us", "median"), p99_min=("p99_us", "min"), p99_max=("p99_us", "max"),
            rp50_med=("read_p50_us", "median")).reset_index()
agg.to_csv("data/bench_v21_summary.csv", index=False)
print(f"{len(df)} runs, {int(df.drops.sum())} drops -> data/bench_v21_summary.csv")
