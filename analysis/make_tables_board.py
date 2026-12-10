#!/usr/bin/env python3
"""Recompute every result table of the revised manuscript (Access-2026-51416)
from the per-run records and per-message files of the emulated-testbed campaign.

Usage:  python3 make_tables.py <results_dir> <out_dir>

<results_dir> is the folder layout of results/ in the supplement, with the
per-message files (recv.csv.gz, pub.csv.gz) of Supplementary_PerMessage_Records.zip
unpacked into it. Writes lab_runs.csv, lab_cells.csv, lab_tests.csv,
lab_saturation.csv, lab_burst_cells.csv, lab_decomp_runs.csv, lab_decomp.csv,
lab_failover_trials.csv, lab_failover.csv and lab_resources.csv to <out_dir>.
Requires numpy, pandas and scipy. The cells of analysis/lab_analysis.ipynb
are the record of how these tables, and the figures, were made.
"""
import json, glob, os, csv, math, sys
import numpy as np, pandas as pd
from scipy import stats

RES = os.path.abspath(sys.argv[1])
OUT = os.path.abspath(sys.argv[2]); os.makedirs(OUT, exist_ok=True)
os.chdir(OUT)

# ---- per-run table
rows = []
for sp in sorted(glob.glob(f"{RES}/**/summary.json", recursive=True)):
    d = os.path.dirname(sp)
    rel = os.path.relpath(d, RES).split(os.sep)
    try:
        s = json.load(open(sp))
    except ValueError:
        print("skipped (empty or invalid summary):", os.path.relpath(d, RES)); continue
    m = json.load(open(f"{d}/meta.json"))
    if len(rel) < 4 or not (rel[-2][:1] == "q" and rel[-2][1:].isdigit()):
        print("skipped (not a measurement run):", os.path.relpath(d, RES)); continue
    rep = rel[-1]; qos = int(rel[-2][1:]); cell = rel[-3]; phase = "/".join(rel[:-3])
    mb, ma = m.get("metrics_before") or {}, m.get("metrics_after") or {}
    def dlt(k):
        a, b = ma.get(k), mb.get(k)
        return (a - b) if isinstance(a, (int, float)) and isinstance(b, (int, float)) else np.nan
    cgb, cga = m.get("cg_before", {}), m.get("cg_after", {})
    dur_wall = m["finished"] - m["started"]
    sub_disc = 0
    with open(f"{d}/events.csv") as f:
        for e in csv.DictReader(f):
            if e["client"].startswith("sub-") and e["event"] == "disconnect":
                sub_disc += 1
    for w in s["workloads"]:
        lat = w["Latency"][0]
        r = dict(phase=phase, cell=cell, qos=qos, rep=rep, workload=w["Name"], publishers=w["Publishers"],
                 target_rate=w["TargetRate"], sent=w["Sent"], unwritten=w["Unwritten"], acked=w["Acked"],
                 unacked=w["Unacked"], resent=w["Resent"], unique=w["UniqueRecv"][0], lost=w["Lost"][0],
                 subs=len(w["UniqueRecv"]), unique_all=sum(w["UniqueRecv"]), lost_all=sum(w["Lost"]),
                 dups=sum(s["duplicates"]), late=sum(s["late"]), duration_s=w["DurationS"],
                 achieved_rate=w["AchievedRate"], throughput=w["Throughput"][0], span_s=w["DeliverySpanS"][0],
                 jitter_ms=w["Jitter"][0] if w["Jitter"][0] is not None else np.nan,
                 q_p50=w["QueueingMs"].get("p50", np.nan), q_p99=w["QueueingMs"].get("p99", np.nan),
                 client_host_cpu=s.get("client_host_cpu_pct"), qfull=dlt("delivery.dropped.queue_full"),
                 dropped=dlt("delivery.dropped"), accepted=dlt("messages.received"), sub_disc=sub_disc,
                 broker_cpu_pct=100 * (cga.get("cpu_edge", 0) - cgb.get("cpu_edge", 0)) / 1e9 / dur_wall if cga else np.nan,
                 client_cpu_pct=100 * (cga.get("cpu_clients", 0) - cgb.get("cpu_clients", 0)) / 1e9 / dur_wall if cga else np.nan,
                 mem_end_gb=cga.get("mem", np.nan) / 1e9 if cga else np.nan, dir=d)
        for k in ("mean", "sd", "min", "p25", "p50", "p75", "p90", "p95", "p99", "p99.9", "max", "n"):
            r["lat_" + k] = lat.get(k, np.nan)
        r["loss_frac"] = r["lost"] / r["sent"] if r["sent"] else np.nan
        rows.append(r)
runs = pd.DataFrame(rows)
runs.drop(columns=["dir"]).to_csv("lab_runs.csv", index=False)

# ---- per-cell means, tests, saturation
from itertools import combinations
def ci(x):
    x = np.asarray(pd.Series(x).dropna(), float)
    if len(x) == 0: return (np.nan, np.nan, 0)
    if len(x) == 1: return (x[0], np.nan, 1)
    return (x.mean(), stats.t.ppf(0.975, len(x)-1) * x.std(ddof=1) / np.sqrt(len(x)), len(x))

main = runs[runs.workload.isin(["paced", "burst"])].copy()
M = ["lat_mean","lat_p50","lat_p95","lat_p99","lat_max","jitter_ms","lost","loss_frac","throughput","achieved_rate",
     "broker_cpu_pct","mem_end_gb","q_p50","q_p99","qfull","sub_disc","late","dups","client_cpu_pct","span_s"]
cells = []
for key, g in main.groupby(["phase","cell","qos"]):
    r = dict(zip(["phase","cell","qos"], key)); r["runs"] = len(g)
    for m in M:
        mu, h, n = ci(g[m]); r[m] = mu; r[m+"_ci"] = h
    for c in ("sent","unique","lost","acked","qfull","late","dups","unwritten","unacked","accepted","sub_disc"):
        r[c+"_tot"] = g[c].sum()
    cells.append(r)
cells = pd.DataFrame(cells)
cells["cpu_per_1000"] = cells.broker_cpu_pct / cells.throughput * 1000   # % of one core per (1000 msg/s)
cells.to_csv("lab_cells.csv", index=False)

def dunn(groups):
    labs = list(groups); allv = np.concatenate([groups[k] for k in labs]); rk = stats.rankdata(allv); n = len(allv)
    _, cnt = np.unique(allv, return_counts=True); tie = (cnt**3 - cnt).sum() / (12*(n-1))
    mr, i = {}, 0
    for k in labs:
        mr[k] = rk[i:i+len(groups[k])].mean(); i += len(groups[k])
    out = []
    for a, b in combinations(labs, 2):
        se = np.sqrt((n*(n+1)/12 - tie) * (1/len(groups[a]) + 1/len(groups[b])))
        z = (mr[a]-mr[b])/se; out.append([a, b, z, 2*stats.norm.sf(abs(z))])
    order = sorted(range(len(out)), key=lambda j: out[j][3]); run_ = 0
    for rnk, j in enumerate(order):
        run_ = max(run_, min(1, (len(out)-rnk)*out[j][3])); out[j].append(run_)
    return out
def cliff(a, b):
    a, b = np.asarray(a), np.asarray(b)
    return (sum((x > b).sum() for x in a) - sum((x < b).sum() for x in a)) / (len(a)*len(b))

tests = []
for (ph, c), g in main.groupby(["phase","cell"]):
    if g.qos.nunique() < 3: continue
    for m in ("lat_p50","lat_p99"):
        grp = {q: g[g.qos==q][m].dropna().values for q in (0,1,2)}
        if min(len(v) for v in grp.values()) < 3: continue
        H, p = stats.kruskal(*grp.values())
        row = dict(phase=ph, cell=c, metric=m, n_per_level=min(len(v) for v in grp.values()), H=H, p=p)
        for a, b, z, praw, padj in dunn(grp):
            row[f"z_{a}v{b}"] = z; row[f"pholm_{a}v{b}"] = padj; row[f"cliff_{a}v{b}"] = cliff(grp[a], grp[b])
        tests.append(row)
tests = pd.DataFrame(tests); tests.to_csv("lab_tests.csv", index=False)

rate = cells[cells.phase=="rate"].copy(); rate["R"] = rate.cell.str[1:].astype(int)
sat = []
for q, g in rate.groupby("qos"):
    g = g.sort_values("R"); base = g.iloc[0].lat_p99
    hit = g[(g.lat_p99 > 10*base) | (g.loss_frac > 0.001) | (g.achieved_rate < 0.95*g.R)]
    sat.append(dict(qos=q, p99_at_500=base, saturation_rate=hit.R.min() if len(hit) else None,
                    highest_unsaturated=g[g.R < (hit.R.min() if len(hit) else 1e9)].R.max()))
sat = pd.DataFrame(sat); sat.to_csv("lab_saturation.csv", index=False)

# ---- burst cells: pooled per-message statistics
import gzip
def pooled(phase, q):
    vals = []
    for d in runs[(runs.phase==phase)&(runs.qos==q)].dir.unique():
        r = pd.read_csv(f"{d}/recv.csv.gz").drop_duplicates(["sub","pub","seq"])
        vals.append(((r.recv_ns - r.send_ns)/1e6).values)
    v = np.concatenate(vals)
    return dict(n=len(v), median=np.median(v), min=v.min(), max=v.max(), sd=v.std(ddof=1),
                p25=np.percentile(v,25), p75=np.percentile(v,75), p95=np.percentile(v,95), p99=np.percentile(v,99))
core = []
for ph in ("baseline","burst","paced_burst","burst_raised"):
    for q in (0,1,2):
        g = runs[(runs.phase==ph)&(runs.qos==q)]
        c = cells[(cells.phase==ph)&(cells.qos==q)].iloc[0]
        p = pooled(ph, q)
        core.append(dict(phase=ph, qos=q, runs=len(g), sent_tot=g.sent.sum(), accepted_tot=g.accepted.sum(), acked_tot=g.acked.sum(),
            unique_tot=g.unique.sum(), dups_tot=g.dups.sum(), lost_tot=g.lost.sum(), lost_mean=c.lost, lost_ci=c.lost_ci,
            qfull_tot=g.qfull.sum(), runs_lost_eq_qfull=int((g.lost==g.qfull).sum()), late_tot=g.late.sum(), sub_disc_tot=g.sub_disc.sum(),
            unwritten_tot=g.unwritten.sum(), unacked_tot=g.unacked.sum(),
            mean=c.lat_mean, mean_ci=c.lat_mean_ci, jitter=c.jitter_ms, span=c.span_s, span_ci=c.span_s_ci,
            thr=c.throughput, thr_ci=c.throughput_ci, cpu=c.broker_cpu_pct, cpu_ci=c.broker_cpu_pct_ci,
            mem=c.mem_end_gb, mem_ci=c.mem_end_gb_ci, q_p99=c.q_p99, **{"pool_"+k: v for k, v in p.items()}))
core = pd.DataFrame(core); core.to_csv("lab_burst_cells.csv", index=False)

# decomposition
dec = []
for f in glob.glob(f"{RES}/decomp/*/q*/r*/decomp.json"):
    d = json.load(open(f)); p = f.split(os.sep)
    dec.append(dict(cell=p[-4], qos=int(p[-3][1:]), rep=p[-2], matched=d["matched"], published=d["published"],
                    **{f"{k}_mean": d["ms"][k]["mean"] for k in "QBNRL"}, **{f"{k}_p50": d["ms"][k]["p50"] for k in "QBNRL"},
                    **{f"{k}_p99": d["ms"][k]["p99"] for k in "QBNRL"}))
dec = pd.DataFrame(dec); dec.to_csv("lab_decomp_runs.csv", index=False)
if len(dec):
    decm = dec.groupby(["cell","qos"]).mean(numeric_only=True).reset_index()
    decm.to_csv("lab_decomp.csv", index=False)

# ---- failover
fo = []
for d in sorted(glob.glob(f"{RES}/failover/*/q*/t*")):
    if not os.path.exists(f"{d}/summary.json"): continue
    m = json.load(open(f"{d}/meta.json")); st = m.get("stop") or {}
    if "issued_ns" not in st: continue
    t0 = st["issued_ns"]; ev = pd.read_csv(f"{d}/events.csv")
    disc = ev[(ev.event=="disconnect") & (ev.t_ns >= t0)]; rec = ev[(ev.event=="reconnected") & (ev.t_ns >= t0)]
    pub_rt = (rec[~rec.client.str.startswith("sub-")].groupby("client").t_ns.min() - t0) / 1e9
    srec = rec[rec.client.str.startswith("sub-")].t_ns.min()
    r = pd.read_csv(f"{d}/recv.csv.gz"); first = r[r.send_ns > t0].recv_ns.min()
    rv = np.sort(r.recv_ns.values); rv = rv[rv >= t0 - 1e9]
    s = json.load(open(f"{d}/summary.json")); w = s["workloads"][0]; p = d.split(os.sep)
    # loss split: messages published before the stop vs after it
    pub = pd.read_csv(f"{d}/pub.csv.gz"); got = set(zip(r.pub, r.seq))
    miss = pub[[ (a, b) not in got for a, b in zip(pub.pub, pub.seq)]]
    fo.append(dict(mode=p[-3], qos=int(p[-2][1:]), trial=p[-1], sub_on_stopped=(st.get("sub_node") == st.get("target")),
                   pubs_disc=disc[~disc.client.str.startswith("sub-")].client.nunique(),
                   pub_reconnect_med=pub_rt.median(), pub_reconnect_p95=pub_rt.quantile(0.95),
                   sub_reconnect=(srec - t0)/1e9 if pd.notna(srec) else np.nan,
                   first_new_msg=(first - t0)/1e9, max_gap=np.diff(rv).max()/1e9,
                   sent=w["Sent"], lost=w["Lost"][0], lost_before_stop=int((miss.app_ns < t0).sum()),
                   lost_after_stop=int((miss.app_ns >= t0).sum()), dups=s["duplicates"][0], resent=w["Resent"]))
fo = pd.DataFrame(fo); fo.to_csv("lab_failover_trials.csv", index=False)
agg = None if fo.empty else fo.groupby(["mode","qos"]).agg(trials=("trial","count"), sub_hit=("sub_on_stopped","sum"),
      pub_rec_med=("pub_reconnect_med","median"), pub_rec_p95=("pub_reconnect_p95", lambda x: np.percentile(x,95)),
      sub_rec_med=("sub_reconnect","median"), sub_rec_p95=("sub_reconnect", lambda x: np.nanpercentile(x,95) if x.notna().any() else np.nan),
      first_med=("first_new_msg","median"), first_p95=("first_new_msg", lambda x: np.percentile(x,95)),
      gap_med=("max_gap","median"), lost=("lost","sum"), lost_mean=("lost","mean"), lost_before=("lost_before_stop","sum"),
      lost_after=("lost_after_stop","sum"), dups=("dups","sum"), resent=("resent","sum")).reset_index()
if agg is not None: agg.to_csv("lab_failover.csv", index=False)

# ---- broker resources from the 1-s sampler
samp = {}
for f in glob.glob(f"{RES}/**/_sampler/*.jsonl", recursive=True):
    ph = os.path.relpath(os.path.dirname(os.path.dirname(f)), RES)
    rows_ = [json.loads(l) for l in open(f) if l.strip()]
    samp.setdefault(ph, []).extend(rows_)
for ph in samp: samp[ph].sort(key=lambda s: s["t"])
def run_res(row):
    m = json.load(open(f"{row.dir}/meta.json")); S = samp.get(row.phase, [])
    w = [s for s in S if m["started"] <= s["t"] <= m["finished"]]
    if len(w) < 3: return pd.Series(dict(ws_gb=np.nan, cpu_peak=np.nan, cpu_mean_s=np.nan, host_cpu=np.nan, load1=np.nan))
    ws = [(s["ctr"]["mqb-broker"][1] - s["ctr"]["mqb-broker"][2]) / 1e9 for s in w]
    cpu = [100*(b["ctr"]["mqb-broker"][0]-a["ctr"]["mqb-broker"][0])/1e6/(b["t"]-a["t"]) for a, b in zip(w, w[1:])]
    host = 100*(w[-1]["cpu"][0]-w[0]["cpu"][0])/max(1, w[-1]["cpu"][1]-w[0]["cpu"][1])
    return pd.Series(dict(ws_gb=np.mean(ws), ws_max_gb=np.max(ws), cpu_peak=np.max(cpu), cpu_mean_s=np.mean(cpu), host_cpu=host,
                          load1=np.max([s["load"][0] for s in w])))
sel = runs.workload.isin(["paced","burst"]) & ~runs.phase.str.startswith("failover") & (runs.phase != "decomp")
res = runs[sel].apply(run_res, axis=1)
runs2 = pd.concat([runs[sel], res], axis=1)
rs = runs2.groupby(["phase","cell","qos"]).agg(ws_gb=("ws_gb","mean"), ws_ci=("ws_gb", lambda x: ci(x)[1]), ws_max=("ws_max_gb","max"),
        cpu_peak=("cpu_peak","mean"), cpu_peak_ci=("cpu_peak", lambda x: ci(x)[1]), host_cpu=("host_cpu","mean"), load1=("load1","mean")).reset_index()
rs.to_csv("lab_resources.csv", index=False)

print("tables written to", OUT)
