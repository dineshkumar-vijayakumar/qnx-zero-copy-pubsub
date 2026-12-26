"""
compare_traces.py -- simulated vs real CAN trace comparison (timing + signal statistics)
QNX mini project | Dineshkumar V
Run:  python3 -I compare_traces.py      (after make_traces.py)
Outputs: data/comparison_summary.csv, figures/fig5_signals_sim_vs_real.png,
         figures/fig6_period_jitter_sim_vs_real.png
"""
import os, numpy as np, pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
D, F = os.path.join(ROOT, "data"), os.path.join(ROOT, "figures")
C_SIM, C_REAL = "#2a78d6", "#eb6834"          # project figure colours (validated pair)
plt.rcParams.update({"font.family": "serif", "font.size": 9, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.grid": True, "grid.color": "#dddddd",
                     "grid.linewidth": 0.6, "legend.frameon": False})

sim = pd.read_csv(os.path.join(D, "sim_can_trace.csv"), comment="#")
real = pd.read_csv(os.path.join(D, "real_can_trace.csv"), comment="#")
raw = pd.read_csv(os.path.join(D, "real_truck_can_raw.csv"), comment="#")
rid = raw.can_id_hex.apply(lambda s: int(s, 16)).astype(np.int64).values
pgn, sa = (rid >> 8) & 0x3FFFF, rid & 0xFF


def timing(t, nominal_ms):
    dt = np.diff(np.asarray(t)) * 1000.0
    dev = (dt - nominal_ms) * 1000.0                                 # us
    return dict(nominal_ms=nominal_ms, frames=len(t), mean_period_ms=dt.mean(),
                jitter_std_us=dev.std(), dev_min_us=dev.min(), dev_max_us=dev.max(),
                abs_dev_p99_us=np.percentile(np.abs(dev), 99)), dev


def signal(v, t):
    v, t = np.asarray(v), np.asarray(t)
    # rate of change on 1-second means, so sensor noise does not dominate
    sec = np.floor(t).astype(int)
    m = pd.Series(v).groupby(sec).mean().values
    rate = np.abs(np.diff(m))
    steps = np.abs(np.diff(v)); steps = steps[steps > 1e-9]
    return dict(min=v.min(), max=v.max(), mean=v.mean(), std=v.std(),
                max_rate_per_s=rate.max(), p99_rate_per_s=np.percentile(rate, 99),
                resolution=steps.min() if steps.size else 0.0)


rows, devs = [], {}
cases = [  # (label, source, timestamps, nominal ms)
    ("10 ms class",   "SIM  0x101 speed",           sim[sim.topic == "speed"].t_s, 10),
    ("10 ms class",   "REAL EEC1 0x0CF00400 (RPM)", raw.t_s[(pgn == 0xF004) & (sa == 0)], 10),
    ("100 ms class",  "SIM  0x2A0 temp",            sim[sim.topic == "temp"].t_s, 100),
    ("100 ms class",  "REAL CCVS1 0x18FEF100 (speed)", real[real.topic == "speed"].t_s, 100),
    ("1000 ms class", "REAL ET1 0x18FEEE00 (coolant)", real[real.topic == "temp"].t_s, 1000),
]
for cls, src, t, nom in cases:
    m, dev = timing(t, nom)
    devs[src] = dev
    rows.append(dict(kind="timing", class_=cls, source=src, **{k: round(v, 3) for k, v in m.items()}))

for topic, unit in [("speed", "km/h"), ("temp", "degC")]:
    for name, df in [("SIM", sim), ("REAL", real)]:
        s = df[df.topic == topic]
        m = signal(s.value, s.t_s)
        rows.append(dict(kind="signal", class_=f"{topic} [{unit}]", source=name,
                         **{k: round(v, 3) for k, v in m.items()}))

# bus load (approx.): frames/s x bits per frame / bitrate
dur_sim, dur_raw = sim.t_s.iloc[-1], raw.t_s.iloc[-1]
rows.append(dict(kind="bus", class_="whole bus", source="SIM (2 IDs, 500 kbit/s, 11-bit)",
                 frames_per_s=round(len(sim) / dur_sim, 1),
                 bus_load_pct=round(len(sim) / dur_sim * 130 / 500_000 * 100, 2)))
rows.append(dict(kind="bus", class_="whole bus", source=f"REAL ({len(np.unique(rid))} IDs, 250 kbit/s J1939, 29-bit)",
                 frames_per_s=round(len(raw) / dur_raw, 1),
                 bus_load_pct=round(len(raw) / dur_raw * 155 / 250_000 * 100, 2)))
summary = pd.DataFrame(rows)
summary.to_csv(os.path.join(D, "comparison_summary.csv"), index=False)
pd.set_option("display.width", 220); pd.set_option("display.max_columns", 30)
print(summary.dropna(axis=1, how="all").to_string(index=False))

# ---------------- figure 5: signals
fig, ax = plt.subplots(2, 1, figsize=(7.0, 4.4), sharex=True)
for a, topic, unit in [(ax[0], "speed", "Speed (km/h)"), (ax[1], "temp", "Coolant temp. (°C)")]:
    s, r = sim[sim.topic == topic], real[real.topic == topic]
    a.plot(s.t_s, s.value, color=C_SIM, lw=1.2, label="Simulated (model)")
    a.plot(r.t_s, r.value, color=C_REAL, lw=1.2, ls="--", label="Real vehicle (public log)")
    a.set_ylabel(unit)
ax[0].legend(loc="lower center", ncol=2)
ax[1].set_xlabel("Time (s)")
ax[0].set_title("CAN signal traces replayed into the QNX middleware: simulated vs real", loc="left", fontsize=9)
fig.tight_layout()
fig.savefig(os.path.join(F, "fig5_signals_sim_vs_real.png"), dpi=300)

# ---------------- figure 6: period deviation
fig, ax = plt.subplots(1, 2, figsize=(7.0, 2.8))
pairs = [(ax[0], "10 ms period", "SIM  0x101 speed", "REAL EEC1 0x0CF00400 (RPM)"),
         (ax[1], "100 ms period", "SIM  0x2A0 temp", "REAL CCVS1 0x18FEF100 (speed)")]
for a, title, ks, kr in pairs:
    lim = max(np.percentile(np.abs(devs[ks]), 99.9), np.percentile(np.abs(devs[kr]), 99.9))
    bins = np.linspace(-lim, lim, 61)
    a.hist(devs[ks], bins=bins, density=True, color=C_SIM, alpha=0.85, label="Simulated",
           edgecolor="white", linewidth=0.4)
    a.hist(devs[kr], bins=bins, density=True, histtype="step", color=C_REAL, lw=1.6,
           label="Real vehicle")
    a.set_title(title, loc="left", fontsize=9)
    a.set_xlabel("Deviation from nominal period (µs)")
    a.set_yticks([])
ax[0].legend(loc="upper left")
fig.tight_layout()
fig.savefig(os.path.join(F, "fig6_period_jitter_sim_vs_real.png"), dpi=300)
print("figures written")
