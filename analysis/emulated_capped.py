#!/usr/bin/env python3
"""Emulated node with the broker's vCPU capped to the Orange Pi Zero 3's CoreMark score
(results/emulated-capped, emulated-testbed/caprun.py): per-run table, per-cell means, saturation point
(the rule of make_tables.py) and burst and paced-burst loss.

Usage:  python3 analysis/emulated_capped.py results/emulated-capped analysis/tables/emulated_capped
Needs only the per-run records (summary.json, meta.json, events.csv). Requires numpy and pandas."""
import csv, glob, json, os, sys
import numpy as np, pandas as pd

RES, OUT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
os.makedirs(OUT, exist_ok=True)
rows = []
for sp in sorted(glob.glob(f"{RES}/**/summary.json", recursive=True)):
    d = os.path.dirname(sp)
    rel = os.path.relpath(d, RES).split(os.sep)
    s = json.load(open(sp)); m = json.load(open(f"{d}/meta.json"))
    rep, qos, cell, phase = rel[-1], int(rel[-2][1:]), rel[-3], "/".join(rel[:-3])
    mb, ma = m.get("metrics_before") or {}, m.get("metrics_after") or {}
    dl = lambda k: (ma.get(k) - mb.get(k)) if isinstance(ma.get(k), (int, float)) and isinstance(mb.get(k), (int, float)) else np.nan
    cgb, cga = m.get("cg_before", {}), m.get("cg_after", {})
    dur = m["finished"] - m["started"]
    sub_disc = sum(1 for e in csv.DictReader(open(f"{d}/events.csv")) if e["client"].startswith("sub-") and e["event"] == "disconnect")
    w = s["workloads"][0]; lat = w["Latency"][0]
    rows.append(dict(phase=phase, cell=cell, qos=qos, rep=rep, sent=w["Sent"], unique=w["UniqueRecv"][0], lost=w["Lost"][0],
                     loss_frac=w["Lost"][0] / w["Sent"], achieved_rate=w["AchievedRate"], throughput=w["Throughput"][0],
                     lat_p50=lat.get("p50", np.nan), lat_p99=lat.get("p99", np.nan), lat_mean=lat.get("mean", np.nan),
                     qfull=dl("delivery.dropped.queue_full"), accepted=dl("messages.received"), sub_disc=sub_disc,
                     broker_cpu_pct=100 * (cga.get("cpu_edge", 0) - cgb.get("cpu_edge", 0)) / 1e9 / dur if cga else np.nan,
                     started=m["started"]))
runs = pd.DataFrame(rows)
runs.to_csv(f"{OUT}/capped_runs.csv", index=False)
cells = runs.groupby(["phase", "cell", "qos"]).agg(runs=("rep", "count"), lat_p50=("lat_p50", "mean"), lat_p99=("lat_p99", "mean"),
                                                   loss_frac=("loss_frac", "mean"), achieved_rate=("achieved_rate", "mean"),
                                                   throughput=("throughput", "mean"), broker_cpu_pct=("broker_cpu_pct", "mean"),
                                                   lost_tot=("lost", "sum"), sent_tot=("sent", "sum"), qfull_tot=("qfull", "sum"),
                                                   sub_disc=("sub_disc", lambda x: int((x > 0).sum()))).reset_index()
cells.to_csv(f"{OUT}/capped_cells.csv", index=False)
rate = cells[cells.phase == "rate"].copy()
sat = []
if len(rate):
    rate["R"] = rate.cell.str[1:].astype(int)
    for q, g in rate.groupby("qos"):
        g = g.sort_values("R"); base = g.iloc[0].lat_p99
        hit = g[(g.lat_p99 > 10 * base) | (g.loss_frac > 0.001) | (g.achieved_rate < 0.95 * g.R)]
        sat.append(dict(qos=q, p99_at_500=base, saturation_rate=hit.R.min() if len(hit) else None,
                        highest_unsaturated=g[g.R < (hit.R.min() if len(hit) else 1e9)].R.max()))
    pd.DataFrame(sat).to_csv(f"{OUT}/capped_saturation.csv", index=False)
pd.set_option("display.width", 220)
print(rate.sort_values(["qos", "R"])[["qos", "R", "runs", "lat_p50", "lat_p99", "loss_frac", "achieved_rate", "throughput", "broker_cpu_pct"]].round(4).to_string(index=False) if len(rate) else "no rate")
print(pd.DataFrame(sat))
b = cells[cells.phase.isin(["burst", "paced_burst"])].copy()
b["loss_pct_pooled"] = 100 * b.lost_tot / b.sent_tot
print(b[["phase", "qos", "runs", "loss_pct_pooled", "qfull_tot", "lost_tot", "sub_disc", "lat_p50", "lat_p99", "throughput", "broker_cpu_pct"]].round(2).to_string(index=False))
