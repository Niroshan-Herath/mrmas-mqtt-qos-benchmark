#!/usr/bin/env python3
"""Analysis of mqbench results for the revised manuscript.

usage: python3 analyze.py RESULTS_DIR OUT_DIR

Needs numpy, pandas, scipy and matplotlib (run on any PC). Produces
  runs.csv       one row per run and workload (the unit of replication)
  cells.csv      per cell: mean of per-run values with 95% Student-t CIs
  tests.csv      Kruskal-Wallis, Dunn-Holm and Cliff's delta across QoS levels
  saturation.csv saturation point per QoS level (rate sweep)
  loss.csv, failover.csv, coloc.csv, decomp.csv
  fig_*.pdf/png  figures of the manuscript
"""
import glob, gzip, json, math, os, sys
from itertools import combinations

import numpy as np
import pandas as pd
from scipy import stats

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

RES, OUT = sys.argv[1], sys.argv[2]
os.makedirs(OUT, exist_ok=True)
QCOL = {0: "#1b9e77", 1: "#d95f02", 2: "#7570b3"}
COUNTERS = ["delivery.dropped.queue_full", "delivery.dropped", "delivery.dropped.expired", "delivery.dropped.too_large",
            "delivery.dropped.no_local", "delivery.dropped.qos0_msg", "messages.dropped", "messages.dropped.no_subscribers",
            "messages.received", "messages.delivered", "messages.acked", "messages.qos0.received",
            "messages.qos1.received", "messages.qos2.received", "packets.publish.received", "packets.publish.inuse",
            "packets.pubrec.inuse", "packets.publish.dropped"]
SATURATION_P99_FACTOR = 10.0   # P99 above 10x its value at the lowest offered rate
SATURATION_LOSS = 0.001         # or loss above 0.1% of sent messages

# ------------------------------------------------------------------ helpers
def ci95(x):
    x = np.asarray([v for v in x if v is not None and not (isinstance(v, float) and math.isnan(v))], float)
    if len(x) == 0:
        return np.nan, np.nan, 0
    m = x.mean()
    if len(x) < 2:
        return m, np.nan, len(x)
    h = stats.t.ppf(0.975, len(x) - 1) * x.std(ddof=1) / math.sqrt(len(x))
    return m, h, len(x)

def cliffs_delta(a, b):
    a, b = np.asarray(a), np.asarray(b)
    if len(a) == 0 or len(b) == 0:
        return np.nan
    gt = sum((x > b).sum() for x in a)
    lt = sum((x < b).sum() for x in a)
    return (gt - lt) / (len(a) * len(b))

def dunn_holm(groups):
    """Dunn's test with tie correction and Holm adjustment. groups: {label: values}"""
    labels = list(groups)
    allv = np.concatenate([groups[k] for k in labels])
    ranks = stats.rankdata(allv)
    n = len(allv)
    _, counts = np.unique(allv, return_counts=True)
    tie = (counts ** 3 - counts).sum() / (12 * (n - 1)) if n > 1 else 0
    mean_r, idx = {}, 0
    for k in labels:
        m = len(groups[k])
        mean_r[k] = ranks[idx:idx + m].mean()
        idx += m
    res = []
    for a, b in combinations(labels, 2):
        na, nb = len(groups[a]), len(groups[b])
        se = math.sqrt((n * (n + 1) / 12 - tie) * (1 / na + 1 / nb))
        z = (mean_r[a] - mean_r[b]) / se if se > 0 else 0
        res.append([a, b, z, 2 * stats.norm.sf(abs(z))])
    order = sorted(range(len(res)), key=lambda i: res[i][3])
    m, running = len(res), 0
    for rank, i in enumerate(order):
        running = max(running, min(1, (m - rank) * res[i][3]))
        res[i].append(running)
    return res

def parse_key(path):
    rel = os.path.relpath(os.path.dirname(path), RES).split(os.sep)
    rep = rel[-1]
    qos = int(rel[-2][1:]) if rel[-2].startswith("q") else None
    if qos is None:            # coloc/<cond>/rN
        return "/".join(rel[:-2]), rel[-2], None, rep
    cell = rel[-3]
    phase = "/".join(rel[:-3])
    return phase, cell, qos, rep

def sampler_window(run_dir, phase, meta):
    """Mean broker CPU (% of one host), EMQX container CPU (% of one core) and memory over the run."""
    cands = glob.glob(os.path.join(run_dir, "sampler_*.jsonl"))
    pdir = os.path.join(RES, *phase.split("/"))
    cands += glob.glob(os.path.join(pdir, "_sampler", "sampler_*.jsonl"))
    clock = (meta.get("clock") or {}).get("offset_ms", 0) / 1e3
    t0, t1 = meta.get("started", 0) + clock, meta.get("finished", 0) + clock
    rows = []
    for f in cands:
        with open(f) as fh:
            for line in fh:
                try:
                    s = json.loads(line)
                except ValueError:
                    continue
                if t0 <= s["t"] <= t1:
                    rows.append(s)
    if len(rows) < 2:
        return {}
    rows.sort(key=lambda s: s["t"])
    a, b = rows[0], rows[-1]
    dt = b["t"] - a["t"]
    out = {"host_cpu_pct": 100 * (b["cpu"][0] - a["cpu"][0]) / max(1, b["cpu"][1] - a["cpu"][1]),
           "load1_max": max(s["load"][0] for s in rows),
           "mem_used_gb": np.mean([(s["mem"][0] - s["mem"][1]) / 1e6 for s in rows])}
    for name in ("mqb-broker",):
        if a["ctr"].get(name) and b["ctr"].get(name):
            out["broker_cpu_pct"] = 100 * (b["ctr"][name][0] - a["ctr"][name][0]) / 1e6 / dt
            out["broker_mem_gb"] = np.mean([(s["ctr"][name][1] - s["ctr"][name][2]) / 1e9 for s in rows if s["ctr"].get(name)])
    return out

# ------------------------------------------------------------------ runs
rows = []
for sp in sorted(glob.glob(os.path.join(RES, "**", "summary.json"), recursive=True)):
    if "/check/" in sp:
        continue
    d = os.path.dirname(sp)
    s = json.load(open(sp))
    meta = json.load(open(os.path.join(d, "meta.json"))) if os.path.exists(os.path.join(d, "meta.json")) else {}
    phase, cell, qos, rep = parse_key(sp)
    mb, ma = meta.get("metrics_before") or {}, meta.get("metrics_after") or {}
    ctr = {c: (ma.get(c, np.nan) - mb.get(c, np.nan)) if isinstance(ma.get(c), (int, float)) else np.nan for c in COUNTERS}
    tcpb = {k: meta.get("tcp_broker_after", {}).get(k, np.nan) - meta.get("tcp_broker_before", {}).get(k, np.nan) for k in ("RetransSegs",)}
    tcpc = {k: meta.get("tcp_client_after", {}).get(k, np.nan) - meta.get("tcp_client_before", {}).get(k, np.nan) for k in ("RetransSegs",)}
    res = sampler_window(d, phase, meta)
    for w in s["workloads"]:
        for si, lat in enumerate(w["Latency"]):
            r = {"phase": phase, "cell": cell, "qos": qos if qos is not None else w["QoS"], "rep": rep, "workload": w["Name"],
                 "type": w["Type"], "sub": si, "publishers": w["Publishers"], "target_rate": w["TargetRate"],
                 "sent": w["Sent"], "written": w["Written"], "unwritten": w["Unwritten"], "acked": w["Acked"],
                 "unacked": w["Unacked"], "resent": w["Resent"], "unique": w["UniqueRecv"][si], "lost": w["Lost"][si],
                 "loss_frac": w["Lost"][si] / w["Sent"] if w["Sent"] else np.nan,
                 "dups": s["duplicates"][si] if si < len(s["duplicates"]) else np.nan,
                 "late": s["late"][si] if si < len(s["late"]) else np.nan,
                 "duration_s": w["DurationS"], "achieved_rate": w["AchievedRate"],
                 "throughput": w["Throughput"][si], "jitter_ms": w["Jitter"][si] if w["Jitter"][si] is not None else np.nan,
                 "q_p50": w["QueueingMs"].get("p50", np.nan), "q_p99": w["QueueingMs"].get("p99", np.nan),
                 "gen_host_cpu": s.get("client_host_cpu_pct", np.nan), "drain_used_s": s.get("drain_used_s"),
                 "tcp_retrans_broker": tcpb["RetransSegs"], "tcp_retrans_client": tcpc["RetransSegs"],
                 "clock_offset_ms": (meta.get("clock") or {}).get("offset_ms", np.nan), "dir": d}
            for k in ("mean", "sd", "min", "p25", "p50", "p75", "p90", "p95", "p99", "p99.9", "max", "n"):
                r["lat_" + k] = lat.get(k, np.nan)
            r.update({"ctr_" + c: v for c, v in ctr.items()})
            r.update(res)
            if "broker_cpu_pct" in res and r["unique"]:
                r["broker_cpu_per_1000"] = res["broker_cpu_pct"] * r["duration_s"] / max(1, r["unique"]) * 1000 / 100
            rows.append(r)
runs = pd.DataFrame(rows)
runs.to_csv(os.path.join(OUT, "runs.csv"), index=False)
print(f"{len(runs)} run rows")
if runs.empty:
    sys.exit(0)

# ------------------------------------------------------------------ cells
metrics = ["lat_p50", "lat_p95", "lat_p99", "lat_mean", "lat_max", "jitter_ms", "lost", "loss_frac", "throughput",
           "achieved_rate", "broker_cpu_pct", "broker_mem_gb", "broker_cpu_per_1000", "host_cpu_pct", "gen_host_cpu",
           "q_p50", "q_p99", "ctr_delivery.dropped.queue_full", "tcp_retrans_broker", "late", "dups"]
cell_rows = []
for key, g in runs[runs["sub"] == 0].groupby(["phase", "cell", "workload", "qos"]):
    r = dict(zip(["phase", "cell", "workload", "qos"], key))
    r["runs"] = len(g)
    for m in metrics:
        if m in g:
            mu, h, n = ci95(g[m].astype(float))
            r[m] = mu
            r[m + "_ci"] = h
    for c in ("sent", "unique", "lost", "dups", "acked", "late"):
        r[c + "_total"] = g[c].sum()
    cell_rows.append(r)
cells = pd.DataFrame(cell_rows)
cells.to_csv(os.path.join(OUT, "cells.csv"), index=False)

# ------------------------------------------------------------------ tests across QoS
test_rows = []
for (phase, cell, wl), g in runs[runs["sub"] == 0].groupby(["phase", "cell", "workload"]):
    if g["qos"].nunique() < 3:
        continue
    for m in ("lat_p50", "lat_p99"):
        groups = {q: g[g["qos"] == q][m].dropna().values for q in (0, 1, 2)}
        if min(len(v) for v in groups.values()) < 2:
            continue
        H, p = stats.kruskal(*groups.values())
        row = {"phase": phase, "cell": cell, "workload": wl, "metric": m, "H": H, "p": p}
        for a, b, z, praw, padj in dunn_holm(groups):
            row[f"dunn_{a}v{b}_z"] = z
            row[f"dunn_{a}v{b}_p_holm"] = padj
            row[f"cliff_{a}v{b}"] = cliffs_delta(groups[a], groups[b])
        test_rows.append(row)
tests = pd.DataFrame(test_rows)
tests.to_csv(os.path.join(OUT, "tests.csv"), index=False)

# ------------------------------------------------------------------ saturation
sat = []
rate = cells[(cells["phase"] == "rate")].copy()
if not rate.empty:
    rate["R"] = rate["cell"].str[1:].astype(int)
    for q, g in rate.groupby("qos"):
        g = g.sort_values("R")
        base = g.iloc[0]["lat_p99"]
        hit = g[(g["lat_p99"] > SATURATION_P99_FACTOR * base) | (g["loss_frac"] > SATURATION_LOSS) |
                (g["achieved_rate"] < 0.95 * g["R"])]
        sat.append({"qos": q, "saturation_rate": hit["R"].min() if len(hit) else None,
                    "last_unsaturated": g[g["R"] < (hit["R"].min() if len(hit) else 1e12)]["R"].max()})
pd.DataFrame(sat).to_csv(os.path.join(OUT, "saturation.csv"), index=False)

# ------------------------------------------------------------------ figures
def savefig(fig, name):
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, name + ".pdf"))
    fig.savefig(os.path.join(OUT, name + ".png"), dpi=200)
    plt.close(fig)

def line_panel(ax, df, x, y, ylabel, logy=False, xlog=False):
    for q in (0, 1, 2):
        g = df[df["qos"] == q].sort_values(x)
        if g.empty:
            continue
        ax.errorbar(g[x], g[y], yerr=g.get(y + "_ci"), color=QCOL[q], marker="o", ms=3, capsize=2, lw=1.2, label=f"QoS {q}")
    ax.set_ylabel(ylabel)
    if logy:
        ax.set_yscale("log")
    if xlog:
        ax.set_xscale("log")
    ax.grid(alpha=0.3, lw=0.5)

if not rate.empty:
    fig, axs = plt.subplots(1, 4, figsize=(12, 3))
    for ax, (y, lab, lg) in zip(axs, [("lat_p50", "Median latency (ms)", True), ("lat_p99", "P99 latency (ms)", True),
                                       ("loss_frac", "Loss (fraction)", False), ("throughput", "Delivered (msg/s)", True)]):
        line_panel(ax, rate, "R", y, lab, logy=lg, xlog=True)
        ax.set_xlabel("Offered rate (msg/s)")
    for s_ in sat:
        if s_["saturation_rate"]:
            for ax in axs:
                ax.axvline(s_["saturation_rate"], color=QCOL[s_["qos"]], ls="--", lw=0.8)
    axs[0].legend(frameon=False, fontsize=8)
    savefig(fig, "fig_rate")

sw = [("pubs", "N", "Publishers"), ("payload_sweep", "B", "Payload (bytes)"), ("fanout", None, "Subscribers")]
if any((cells["phase"] == p).any() for p, _, _ in sw):
    fig, axs = plt.subplots(2, 3, figsize=(11, 5))
    for j, (p, pre, lab) in enumerate(sw):
        g = cells[cells["phase"] == p].copy()
        if g.empty:
            continue
        if pre:
            g["x"] = g["cell"].str[len(pre):].astype(float)
        else:
            order = {"sub1": 0, "sub2": 1, "sub4": 2, "shared4": 3}
            g["x"] = g["cell"].map(order)
            axs[0, j].set_xticks(range(4), ["1", "2", "4", "shared 4"]); axs[1, j].set_xticks(range(4), ["1", "2", "4", "shared 4"])
        line_panel(axs[0, j], g, "x", "lat_p99", "P99 latency (ms)", logy=True, xlog=bool(pre))
        line_panel(axs[1, j], g, "x", "loss_frac", "Loss (fraction)", xlog=bool(pre))
        axs[1, j].set_xlabel(lab)
    axs[0, 0].legend(frameon=False, fontsize=8)
    savefig(fig, "fig_sweeps")

net = cells[cells["phase"].str.startswith("network/")].copy()
if not net.empty:
    net["cond"] = net["phase"].str.split("/").str[1]
    conds = [c for c in ("wired", "wifi", "wifi_bg", "wifi_netem") if c in set(net["cond"])]
    fig, axs = plt.subplots(1, 3, figsize=(10, 3))
    for ax, (y, lab) in zip(axs, [("lat_p50", "Median (ms)"), ("lat_p99", "P99 (ms)"), ("loss_frac", "Loss (fraction)")]):
        for i, q in enumerate((0, 1, 2)):
            g = net[net["qos"] == q].set_index("cond").reindex(conds)
            ax.bar(np.arange(len(conds)) + (i - 1) * 0.27, g[y], 0.27, yerr=g[y + "_ci"], color=QCOL[q], label=f"QoS {q}", capsize=2)
        ax.set_xticks(range(len(conds)), conds, rotation=20); ax.set_ylabel(lab); ax.grid(axis="y", alpha=0.3)
    axs[0].legend(frameon=False, fontsize=8)
    savefig(fig, "fig_net")

br = cells[cells["phase"].str.startswith("brokers/") & cells["cell"].str.startswith("R")].copy()
if not br.empty:
    br["broker"] = br["phase"].str.split("/").str[1]
    br["R"] = br["cell"].str[1:].astype(int)
    fig, axs = plt.subplots(1, 3, figsize=(11, 3), sharey=True)
    for ax, q in zip(axs, (0, 1, 2)):
        for b, st in zip(("emqx", "mosquitto", "nanomq"), ("-o", "--s", ":^")):
            g = br[(br["broker"] == b) & (br["qos"] == q)].sort_values("R")
            ax.errorbar(g["R"], g["lat_p99"], yerr=g["lat_p99_ci"], fmt=st, ms=3, capsize=2, label=b)
        ax.set_xscale("log"); ax.set_yscale("log"); ax.set_title(f"QoS {q}"); ax.set_xlabel("Offered rate (msg/s)"); ax.grid(alpha=0.3)
    axs[0].set_ylabel("P99 latency (ms)"); axs[0].legend(frameon=False, fontsize=8)
    savefig(fig, "fig_brokers")

# decomposition
drows = []
for f in glob.glob(os.path.join(RES, "decomp", "*", "q*", "r*", "decomp.json")):
    d = json.load(open(f))
    parts = f.split(os.sep)
    drows.append({"cell": parts[-4], "qos": int(parts[-3][1:]), "rep": parts[-2], "matched": d["matched"], "published": d["published"],
                  **{f"{k}_p50": d["ms"][k].get("p50") for k in "QBNRL"}, **{f"{k}_mean": d["ms"][k].get("mean") for k in "QBNRL"}})
if drows:
    dec = pd.DataFrame(drows)
    dec.to_csv(os.path.join(OUT, "decomp_runs.csv"), index=False)
    agg = dec.groupby(["cell", "qos"]).mean(numeric_only=True).reset_index()
    agg.to_csv(os.path.join(OUT, "decomp.csv"), index=False)
    cells_order = sorted(agg["cell"].unique(), key=lambda c: (c == "burst", int(c[1:]) if c[1:].isdigit() else 0))
    fig, ax = plt.subplots(figsize=(7, 3))
    x = 0
    ticks = []
    for c in cells_order:
        for q in (0, 1, 2):
            g = agg[(agg["cell"] == c) & (agg["qos"] == q)]
            if g.empty:
                continue
            bottom = 0
            for k, col in zip("QBNR", ("#4c72b0", "#dd8452", "#55a868", "#8172b3")):
                v = g[f"{k}_mean"].iloc[0]
                ax.bar(x, v, 0.8, bottom=bottom, color=col, label=k if x == 0 else None)
                bottom += v
            ticks.append((x, f"{c}\nQoS{q}"))
            x += 1
        x += 0.6
    ax.set_xticks([t[0] for t in ticks], [t[1] for t in ticks], fontsize=6)
    ax.set_ylabel("Mean latency (ms)"); ax.legend(frameon=False, fontsize=8, ncol=4); ax.set_yscale("log")
    savefig(fig, "fig_decomp")

# burst: pooled box plots and latency vs elapsed publish time
def load_recv(d):
    p = os.path.join(d, "recv.csv.gz")
    if not os.path.exists(p):
        return None
    df = pd.read_csv(p)
    return df.drop_duplicates(["sub", "pub", "seq"])

burst_cells = [("baseline", "low"), ("burst", "default"), ("paced_burst", None), ("burst_raised", "raised")]
pooled = {}
for phase, cell in burst_cells:
    for q in (0, 1, 2):
        lats = []
        for d in glob.glob(os.path.join(RES, phase, cell or "*", f"q{q}", "r*")):
            df = load_recv(d)
            if df is not None:
                lats.append((df["recv_ns"] - df["send_ns"]).values / 1e6)
        if lats:
            pooled[(phase, q)] = np.concatenate(lats)
if pooled:
    rowsb = []
    for (phase, q), v in pooled.items():
        rowsb.append({"phase": phase, "qos": q, "n": len(v), "mean": v.mean(), "sd": v.std(ddof=1), "min": v.min(),
                      **{f"p{p}": np.percentile(v, p) for p in (25, 50, 75, 95, 99)}, "max": v.max()})
    pd.DataFrame(rowsb).to_csv(os.path.join(OUT, "burst_pooled.csv"), index=False)
    fig, ax = plt.subplots(figsize=(8, 3))
    keys = [k for k in [(p, q) for p, _ in burst_cells for q in (0, 1, 2)] if k in pooled]
    bp = ax.boxplot([pooled[k] for k in keys], whis=1.5, showfliers=True, flierprops={"marker": "x", "ms": 2, "alpha": 0.3})
    ax.set_xticks(range(1, len(keys) + 1), [f"{p}\nQoS{q}" for p, q in keys], fontsize=7)
    ax.set_yscale("log"); ax.set_ylabel("Latency (ms)"); ax.grid(axis="y", alpha=0.3)
    savefig(fig, "fig_burst_box")

    fig, axs = plt.subplots(1, 3, figsize=(11, 3), sharey=True)
    for ax, q in zip(axs, (0, 1, 2)):
        for phase, col in (("burst", "k"), ("burst_raised", "tab:red")):
            series = []
            for d in glob.glob(os.path.join(RES, phase, "*", f"q{q}", "r*")):
                df = load_recv(d)
                if df is None or df.empty:
                    continue
                t0 = json.load(open(os.path.join(d, "summary.json")))["release_ns"]
                b = ((df["send_ns"] - t0) // 10_000_000).astype(int)
                series.append(((df["recv_ns"] - df["send_ns"]) / 1e6).groupby(b).mean())
            if series:
                m = pd.concat(series, axis=1)
                mu = m.mean(axis=1)
                h = m.std(axis=1, ddof=1) / np.sqrt(m.count(axis=1)) * stats.t.ppf(0.975, np.maximum(1, m.count(axis=1) - 1))
                ax.plot(mu.index * 10, mu, color=col, lw=1, label=phase)
                ax.fill_between(mu.index * 10, mu - h, mu + h, color=col, alpha=0.2, lw=0)
        ax.set_title(f"QoS {q}"); ax.set_xlabel("Publish time after release (ms)"); ax.grid(alpha=0.3)
    axs[0].set_ylabel("Latency (ms)"); axs[0].legend(frameon=False, fontsize=8)
    savefig(fig, "fig_burst_time")

# loss accounting (burst default vs raised)
lt = runs[runs["phase"].isin(["burst", "burst_raised"]) & (runs["sub"] == 0)]
if not lt.empty:
    loss = lt.groupby(["phase", "qos"]).agg(runs=("rep", "count"), sent=("sent", "sum"), unwritten=("unwritten", "sum"),
                                            unacked=("unacked", "sum"), acked=("acked", "sum"), unique=("unique", "sum"),
                                            lost=("lost", "sum"), late=("late", "sum"),
                                            queue_full=("ctr_delivery.dropped.queue_full", "sum"),
                                            dropped=("ctr_delivery.dropped", "sum"),
                                            tcp_retrans_broker=("tcp_retrans_broker", "sum")).reset_index()
    per_run_match = lt.assign(match=lt["lost"] == lt["ctr_delivery.dropped.queue_full"]).groupby(["phase", "qos"])["match"].mean()
    loss = loss.merge(per_run_match.rename("frac_runs_lost_eq_queue_full").reset_index(), on=["phase", "qos"])
    loss.to_csv(os.path.join(OUT, "loss.csv"), index=False)

# failover
frows = []
for d in glob.glob(os.path.join(RES, "failover", "*", "q*", "t*")):
    if not os.path.exists(os.path.join(d, "summary.json")):
        continue
    meta = json.load(open(os.path.join(d, "meta.json")))
    st = meta.get("stop") or {}
    if "issued_ns" not in st:
        continue
    ev = pd.read_csv(os.path.join(d, "events.csv"))
    t_stop = st["issued_ns"]
    disc = ev[(ev["event"] == "disconnect") & (ev["t_ns"] >= t_stop)]
    rec = ev[(ev["event"] == "reconnected") & (ev["t_ns"] >= t_stop)]
    rec_t = (rec.groupby("client")["t_ns"].min() - t_stop) / 1e9
    df = load_recv(d)
    first = np.nan
    if df is not None:
        after = df[df["send_ns"] > t_stop]
        if len(after):
            first = (after["recv_ns"].min() - t_stop) / 1e9
    s = json.load(open(os.path.join(d, "summary.json")))
    w = s["workloads"][0]
    parts = d.split(os.sep)
    frows.append({"mode": parts[-3], "qos": int(parts[-2][1:]), "trial": parts[-1], "target": st.get("target"),
                  "sub_node": st.get("sub_node"), "clients_disconnected": disc["client"].nunique(),
                  "reconnect_median_s": rec_t.median() if len(rec_t) else np.nan,
                  "reconnect_p95_s": rec_t.quantile(0.95) if len(rec_t) else np.nan,
                  "first_msg_s": first, "sent": w["Sent"], "lost": w["Lost"][0], "dups": s["duplicates"][0],
                  "resent": w["Resent"], "stop_cmd_s": (st.get("returned_ns", t_stop) - t_stop) / 1e9})
if frows:
    fo = pd.DataFrame(frows)
    fo.to_csv(os.path.join(OUT, "failover_runs.csv"), index=False)
    fo.groupby(["mode", "qos"]).agg(trials=("trial", "count"), reconnect_median_s=("reconnect_median_s", "median"),
                                    reconnect_p95_s=("reconnect_p95_s", lambda x: np.nanpercentile(x, 95)),
                                    first_msg_median_s=("first_msg_s", "median"), first_msg_p95_s=("first_msg_s", lambda x: np.nanpercentile(x, 95)),
                                    lost=("lost", "sum"), dups=("dups", "sum")).reset_index().to_csv(os.path.join(OUT, "failover.csv"), index=False)

# co-location: container resources and probe latency
crow = []
for f in glob.glob(os.path.join(RES, "coloc", "*", "r*", "sampler_*.jsonl")):
    cond = f.split(os.sep)[-3]
    smp = [json.loads(l) for l in open(f)]
    if len(smp) < 3:
        continue
    a, b = smp[0], smp[-1]
    dt = b["t"] - a["t"]
    names = set(a["ctr"]) & set(b["ctr"])
    r = {"cond": cond, "rep": f.split(os.sep)[-2], "host_cpu_pct": 100 * (b["cpu"][0] - a["cpu"][0]) / (b["cpu"][1] - a["cpu"][1]),
         "load1_mean": np.mean([s["load"][0] for s in smp]), "load1_max": max(s["load"][0] for s in smp),
         "mem_used_gb": np.mean([(s["mem"][0] - s["mem"][1]) / 1e6 for s in smp])}
    for n in names:
        if a["ctr"][n] and b["ctr"][n]:
            r[f"cpu_{n}"] = 100 * (b["ctr"][n][0] - a["ctr"][n][0]) / 1e6 / dt
            r[f"mem_{n}"] = np.mean([(s["ctr"][n][1] - s["ctr"][n][2]) / 1e9 for s in smp if s["ctr"].get(n)])
    crow.append(r)
if crow:
    pd.DataFrame(crow).to_csv(os.path.join(OUT, "coloc_resources.csv"), index=False)
co = runs[runs["phase"] == "coloc"]
if not co.empty:
    co.groupby(["cell", "workload"]).agg(runs=("rep", "count"), p50=("lat_p50", "mean"), p99=("lat_p99", "mean"),
                                        lost=("lost", "mean")).reset_index().to_csv(os.path.join(OUT, "coloc.csv"), index=False)

# monitoring overhead
for f in glob.glob(os.path.join(RES, "overhead", "sampler_*.jsonl")):
    smp = [json.loads(l) for l in open(f)]
    a, b = smp[0], smp[-1]
    dt = b["t"] - a["t"]
    hz = os.sysconf("SC_CLK_TCK")
    oh = {n: 100 * (b["proc"].get(n, 0) - a["proc"].get(n, 0)) / hz / dt for n in b["proc"]}
    if "mqb-broker" in a["ctr"] and a["ctr"]["mqb-broker"]:
        oh["emqx_idle"] = 100 * (b["ctr"]["mqb-broker"][0] - a["ctr"]["mqb-broker"][0]) / 1e6 / dt
    json.dump(oh, open(os.path.join(OUT, "monitoring_overhead_pct_of_one_core.json"), "w"), indent=1)
print("written to", OUT)
