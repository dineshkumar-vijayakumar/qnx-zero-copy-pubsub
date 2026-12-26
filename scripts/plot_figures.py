"""Draw the paper figures from data/bench_v21_summary.csv.
Run from the repository root:  python3 scripts/plot_figures.py
Output: figures/*.png (300 dpi) and figures/*.pdf (vector)."""
import os, pandas as pd, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FixedLocator, NullLocator
import sys
SRC = sys.argv[1] if len(sys.argv) > 1 else "data/bench_v21_summary.csv"
TAG = sys.argv[2] if len(sys.argv) > 2 else ""
a = pd.read_csv(SRC)
plt.rcParams.update({"font.family":"serif","font.serif":["DejaVu Serif"],"font.size":8,
    "axes.labelsize":8,"legend.fontsize":7,"xtick.labelsize":7,"ytick.labelsize":7,
    "axes.linewidth":0.6,"axes.edgecolor":"#555555","xtick.color":"#333333","ytick.color":"#333333"})
STY = {"SRR":dict(color="#2a78d6",marker="o",ls="-",label="SRR (copy, MsgSend)"),
       "IOV":dict(color="#eb6834",marker="s",ls="--",label="IOV (MsgSendvs)"),
       "ZC": dict(color="#1baf7a",marker="^",ls="-",label="ZC (proposed, zero-copy)")}
def style(ax):
    ax.grid(True,color="#e4e4e2",lw=0.5); ax.set_axisbelow(True)
    for s in ("top","right"): ax.spines[s].set_visible(False)
def save(fig,n):
    os.makedirs("figures",exist_ok=True); fig.tight_layout(pad=0.3)
    fig.savefig("figures/"+n+TAG+".png",dpi=300); fig.savefig("figures/"+n+TAG+".pdf"); plt.close(fig)
def line(ax,d,x,y,ylo,yhi,t):
    s=STY[t]
    ax.errorbar(d[x],d[y],yerr=[d[y]-d[ylo],d[yhi]-d[y]],color=s["color"],marker=s["marker"],ls=s["ls"],
                lw=1.4,ms=4.5,mec="white",mew=0.6,capsize=2,elinewidth=0.7,label=s["label"])
sizes={16:"16B",256:"256B",1024:"1KB",4096:"4KB",16384:"16KB",65536:"64KB",262144:"256KB",1048576:"1MB"}

# Fig 1 payload sweep, median of per-run p50, bars = min..max over 5 runs
fig,ax=plt.subplots(figsize=(3.5,2.4))
for t in ["SRR","IOV","ZC"]:
    line(ax,a[(a.exp=="E1")&(a.transport==t)].sort_values("payload_B"),"payload_B","p50_med","p50_min","p50_max",t)
ax.set_xscale("log",base=2); ax.set_yscale("log")
ax.xaxis.set_major_locator(FixedLocator(list(sizes))); ax.xaxis.set_minor_locator(NullLocator())
ax.set_xticklabels(list(sizes.values())); ax.set_xlabel("Payload size"); ax.set_ylabel("Median latency (µs)")
style(ax); ax.legend(frameon=False,loc="upper left"); save(fig,"fig1_payload_latency")

# Fig 2 fan-out, (a) 1 KB (b) 64 KB
fig,axes=plt.subplots(1,2,figsize=(7.16,2.4))
for ax,exp,ttl in [(axes[0],"E2","(a) 1 KB payload"),(axes[1],"E2b","(b) 64 KB payload")]:
    for t in ["SRR","IOV","ZC"]:
        line(ax,a[(a.exp==exp)&(a.transport==t)].sort_values("subs"),"subs","p50_med","p50_min","p50_max",t)
    ax.set_xticks([1,2,4,8]); ax.set_xlabel("Number of subscribers"); ax.set_ylabel("Median latency (µs)")
    ax.set_ylim(0,None); ax.set_title(ttl,fontsize=8); style(ax)
axes[0].legend(frameon=False,loc="upper left"); save(fig,"fig2_fanout")

# Fig 3 stress
e3=a[a.exp=="E3"]
conds=[((10,0),"Idle,\nprio 10"),((10,1),"Stress,\nprio 10"),((20,1),"Stress,\nprio 20 (RT)")]
fig,axes=plt.subplots(1,2,figsize=(7.16,2.5)); bw=0.26
for ax,m,ttl in [(axes[0],"p50","(a) Median latency"),(axes[1],"p99","(b) 99th-percentile latency")]:
    for j,t in enumerate(["SRR","IOV","ZC"]):
        rows=[e3[(e3.transport==t)&(e3.prio==p)&(e3.stress==st)].iloc[0] for (p,st),_ in conds]
        v=[r[m+"_med"] for r in rows]; lo=[r[m+"_med"]-r[m+"_min"] for r in rows]; hi=[r[m+"_max"]-r[m+"_med"] for r in rows]
        xs=[i+(j-1)*(bw+0.02) for i in range(3)]; s=STY[t]
        ax.bar(xs,v,width=bw,color=s["color"],edgecolor="white",lw=0.8,label=s["label"],
               hatch={"SRR":"","IOV":"////","ZC":""}[t],yerr=[lo,hi],error_kw=dict(elinewidth=0.7,capsize=2,ecolor="#333333"))
        for x,val,h in zip(xs,v,hi):
            ax.text(x,(val+h)*1.15,f"{val:.0f}" if val>=10 else f"{val:.1f}",ha="center",va="bottom",fontsize=6,color="#333333")
    ax.set_yscale("log"); ax.set_ylim(1,200000); ax.set_xticks(range(3)); ax.set_xticklabels([c[1] for c in conds])
    ax.set_ylabel("Latency (µs, log)"); ax.set_title(ttl,fontsize=8); style(ax); ax.grid(False,axis="x")
axes[0].legend(frameon=False,loc="upper left"); save(fig,"fig3_stress_priority")

# Fig 4 latency incl. full read
fig,ax=plt.subplots(figsize=(3.5,2.4))
for t in ["SRR","IOV","ZC"]:
    d=a[(a.exp=="E1")&(a.transport==t)].sort_values("payload_B"); s=STY[t]
    ax.plot(d.payload_B,d.rp50_med,color=s["color"],marker=s["marker"],ls=s["ls"],lw=1.4,ms=4.5,mec="white",mew=0.6,label=s["label"])
ax.set_xscale("log",base=2); ax.set_yscale("log")
ax.xaxis.set_major_locator(FixedLocator(list(sizes))); ax.xaxis.set_minor_locator(NullLocator())
ax.set_xticklabels(list(sizes.values())); ax.set_xlabel("Payload size"); ax.set_ylabel("Median latency incl. read (µs)")
style(ax); ax.legend(frameon=False,loc="upper left"); save(fig,"fig4_payload_read")
print("ok")
