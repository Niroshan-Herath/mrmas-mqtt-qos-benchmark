#!/usr/bin/env python3
"""Tables for the board experiments added on 9-10 Dec 2026 (Section IV-I of the paper):
20-minute runs, contention from a second Wi-Fi station, the real PeraSwarm stack and
failover of a two-board cluster.

usage: python3 board_extras.py <results_dir> <out_dir>

<results_dir> is the repository's results/ folder (with results/board and
results/board-failover); the per-message files (recv.csv.gz, pub.csv.gz) from the
Zenodo archive must be unpacked into it for the endurance and failover tables.
Needs numpy and pandas.
"""
import glob, json, os, sys
import numpy as np
import pandas as pd

RES, OUT = sys.argv[1], sys.argv[2]
B, FO = os.path.join(RES, "board"), os.path.join(RES, "board-failover", "failover")
os.makedirs(OUT, exist_ok=True)


def summary(d):
    s = json.load(open(os.path.join(d, "summary.json")))
    return s, s["workloads"][0]


# ---- 1. 20-minute runs (phase endurance): per-minute loss and latency, broker and board state
END = os.path.join(B, "endurance")
rates = {0: 2000, 1: 2000, 2: 500}
per_min, summ = [], []
smp = [json.loads(l) for l in open(glob.glob(os.path.join(END, "_sampler", "*.jsonl"))[0])]
st = pd.DataFrame({"t": [x["t"] for x in smp], "temp_C": [x.get("temp_mC", np.nan) / 1000 for x in smp],
                   "freq_min_MHz": [min(x["freq_khz"]) / 1000 if x.get("freq_khz") else np.nan for x in smp]})
ctr = np.array([x.get("ctr", {}).get("mqb-broker", [np.nan, np.nan])[:2] for x in smp], float)
st["broker_mem_MB"] = ctr[:, 1] / 2**20
st["broker_cpu_pct_core"] = np.r_[np.nan, np.diff(ctr[:, 0]) / 1e6 / np.diff(st.t.values) * 100]
for q in (0, 1, 2):
    d = os.path.join(END, "cap", f"q{q}", "r1")
    s, w = summary(d)
    m = json.load(open(os.path.join(d, "meta.json")))
    t0 = s["release_ns"]
    r = pd.read_csv(os.path.join(d, "recv.csv.gz"), usecols=["send_ns", "recv_ns"])
    p = pd.read_csv(os.path.join(d, "pub.csv.gz"), usecols=["app_ns"])
    r["min"] = ((r.send_ns - t0) // 60e9).astype(int)
    p["min"] = ((p.app_ns - t0) // 60e9).astype(int)
    r["lat"] = (r.recv_ns - r.send_ns) / 1e6
    t = pd.DataFrame({"sent": p.groupby("min").size(), "recv": r.groupby("min").size()}).fillna(0)
    t["lost"] = t.sent - t.recv
    t = t.join(r.groupby("min").lat.quantile([0.5, 0.99]).unstack().rename(columns={0.5: "p50_ms", 0.99: "p99_ms"}))
    t = t[(t.index >= 0) & (t.index < 20)]
    t["qos"] = q
    per_min.append(t.reset_index())
    off = m["clock"]["offset_ms"] / 1e3 if m.get("clock") else 0
    seg = st[(st.t >= s["release_ns"] / 1e9 + off) & (st.t <= s["publish_end_ns"] / 1e9 + off)]
    mb, ma = m["metrics_before"], m["metrics_after"]
    summ.append(dict(qos=q, rate_msg_s=rates[q], sent=w["Sent"], lost=w["Lost"][0],
                     queue_full_drops=ma.get("delivery.dropped.queue_full", 0) - mb.get("delivery.dropped.queue_full", 0),
                     p99_per_minute_min=t.p99_ms.min(), p99_per_minute_max=t.p99_ms.max(),
                     temp_max_C=seg.temp_C.max(), cpu_clock_min_MHz=seg.freq_min_MHz.min(),
                     broker_mem_MB_min=seg.broker_mem_MB.min(), broker_mem_MB_max=seg.broker_mem_MB.max(),
                     broker_cpu_pct_core_median=seg.broker_cpu_pct_core.median()))
    if q == 1:   # the slow interval: per-second delivery and acknowledgement round trip
        rp = pd.read_csv(os.path.join(d, "pub.csv.gz"), usecols=["app_ns", "write_ns", "ack_ns"])
        rp["s"] = ((rp.app_ns - t0) // 1e9).astype(int)
        sec = pd.DataFrame({"delivered": ((r.recv_ns - t0) // 1e9).astype(int).value_counts().sort_index(),
                            "ack_p50_ms": ((rp.ack_ns - rp.write_ns) / 1e6).groupby(rp.s).median()})
        sec.index.name = "second"
        sec.to_csv(os.path.join(OUT, "endurance_qos1_per_second.csv"))
        lostp = pd.read_csv(os.path.join(d, "pub.csv.gz"), usecols=["pub", "seq", "app_ns"])
        got = set(zip(*[pd.read_csv(os.path.join(d, "recv.csv.gz"), usecols=["pub", "seq"])[c] for c in ("pub", "seq")]))
        miss = lostp[[(a, b) not in got for a, b in zip(lostp.pub, lostp.seq)]]
        a, b_ = (miss.app_ns.min() - t0) / 1e9, (miss.app_ns.max() - t0) / 1e9
        spell = sec.loc[int(a) + 1:int(b_)]
        summ[-1].update(loss_from_s=a, loss_to_s=b_, spell_ack_p50_median_ms=spell.ack_p50_ms.median(),
                        spell_delivered_median_per_s=spell.delivered.median())
pd.concat(per_min).to_csv(os.path.join(OUT, "endurance_per_minute.csv"), index=False)
pd.DataFrame(summ).to_csv(os.path.join(OUT, "endurance_summary.csv"), index=False)


# ---- 2. per-cell summaries of the background-traffic and PeraSwarm co-location runs
def collect(phase):
    rows = []
    for d in sorted(glob.glob(os.path.join(B, phase, "*", "*", "q*", "r*"))):
        if not os.path.exists(os.path.join(d, "summary.json")):
            continue
        s, w = summary(d)
        L = w["Latency"][0]
        p = d.split(os.sep)
        rows.append(dict(condition=p[-4], cell=p[-3], qos=int(p[-2][1:]), run=p[-1], sent=w["Sent"], lost=w["Lost"][0],
                         p50_ms=L.get("p50"), p99_ms=L.get("p99"), ack_p50_ms=w["AckMs"].get("p50")))
    df = pd.DataFrame(rows)
    df["lost_pct"] = df.lost / df.sent * 100
    df.to_csv(os.path.join(OUT, f"{phase}_runs.csv"), index=False)
    df.groupby(["cell", "qos", "condition"]).agg(runs=("run", "count"), lost_pct=("lost_pct", "mean"),
        lost_pct_min=("lost_pct", "min"), lost_pct_max=("lost_pct", "max"), p50_ms=("p50_ms", "median"),
        p99_ms=("p99_ms", "median"), ack_p50_ms=("ack_p50_ms", "median")).round(2).reset_index().to_csv(
        os.path.join(OUT, f"{phase}_cells.csv"), index=False)


collect("wifi_bg")
collect("coloc_pera")
calib = os.path.join(B, "wifi_bg", "sink_calib.csv")
if os.path.exists(calib):
    c = pd.read_csv(calib)
    c[c.packets > 0].to_csv(os.path.join(OUT, "background_calibration.csv"), index=False)

# ---- 3. the real PeraSwarm stack: what it publishes and what it costs the broker board
P = os.path.join(B, "pera")
tm = json.load(open(os.path.join(P, "trace_meta.json")))
tr = pd.read_csv(os.path.join(P, "peraswarm_trace_v1.csv"))
dur = tm["record_end"] - tm["record_start"]
tr["kind"] = tr.topic.str.replace(r"^v1/", "", regex=True).str.replace(r"/\d+(/|$)", r"/{id}\1", regex=True)
g = tr.groupby("kind").agg(messages=("size", "size"), payload_mean_B=("size", "mean"), payload_max_B=("size", "max"),
                           qos=("qos", lambda x: "/".join(map(str, sorted(set(x)))))).sort_values("messages", ascending=False)
g["msg_per_s"] = g.messages / dur
g["share_pct"] = g.messages / len(tr) * 100
g.round(2).to_csv(os.path.join(OUT, "peraswarm_trace_by_topic.csv"))


def res_use(path):
    S = [json.loads(l) for l in open(path)]
    t = np.array([x["t"] for x in S])
    out = {}
    for n in sorted(set().union(*[x.get("ctr", {}).keys() for x in S])):
        c = np.array([x.get("ctr", {}).get(n, [np.nan, np.nan])[0] for x in S], float)
        mem = np.array([x.get("ctr", {}).get(n, [np.nan, np.nan])[1] for x in S], float)
        ok = ~np.isnan(c)
        if ok.sum() > 2:
            out[n] = dict(cpu_pct_core=(c[ok][-1] - c[ok][0]) / 1e6 / (t[ok][-1] - t[ok][0]) * 100,
                          mem_MB=np.nanmedian(mem) / 2**20)
    return out


rows = [dict(container=k, **v) for k, v in res_use(os.path.join(P, "sampler_pera_running.jsonl")).items()]
pd.DataFrame(rows).round(1).to_csv(os.path.join(OUT, "peraswarm_resources.csv"), index=False)
with open(os.path.join(OUT, "peraswarm_summary.txt"), "w") as f:
    f.write(f"recorded {len(tr)} messages in {dur:.0f} s = {len(tr) / dur:.2f} msg/s; "
            f"QoS shares {({int(k): float(v) for k, v in (tr.qos.value_counts(normalize=True) * 100).round(1).items()})}; "
            f"payload mean {tr['size'].mean():.1f} B, max {tr['size'].max()} B\n")

# ---- 4. failover on two boards (clients on a PC; endpoint lb.py; new cluster per trial)
rows = []
for d in sorted(glob.glob(os.path.join(FO, "*", "q*", "t*"))):
    if not os.path.exists(os.path.join(d, "summary.json")):
        continue
    stp = json.load(open(os.path.join(d, "meta.json")))["stop"]
    t0 = stp["issued_ns"]
    ev = pd.read_csv(os.path.join(d, "events.csv"))
    disc = ev[(ev.event == "disconnect") & (ev.t_ns >= t0)]
    rec = ev[(ev.event == "reconnected") & (ev.t_ns >= t0)]
    pd_ = disc[~disc.client.str.startswith("sub-")].groupby("client").t_ns.min()
    pr_ = rec[~rec.client.str.startswith("sub-")].groupby("client").t_ns.min()
    both = pd.concat([pd_, pr_], axis=1, keys=["d", "r"]).dropna()
    srec = rec[rec.client.str.startswith("sub-")].t_ns.min()
    r = pd.read_csv(os.path.join(d, "recv.csv.gz"))
    rv = np.sort(r.recv_ns.values)
    rv = rv[rv >= t0 - 1e9]
    s, w = summary(d)
    p = d.split(os.sep)
    rows.append(dict(mode=p[-3], qos=int(p[-2][1:]), trial=p[-1], stopped_node=stp["target"],
                     subscriber_node=stp.get("sub_node"), publishers_disconnected=len(pd_), publishers_reconnected=len(pr_),
                     stop_to_disconnect_s=(both.d.median() - t0) / 1e9, disconnect_to_reconnect_s=(both.r - both.d).median() / 1e9,
                     publishers_reconnect_median_s=(pr_.median() - t0) / 1e9 if len(pr_) else np.nan,
                     subscriber_reconnect_s=(srec - t0) / 1e9 if pd.notna(srec) else np.nan,
                     largest_delivery_gap_s=np.diff(rv).max() / 1e9, sent=w["Sent"], lost=w["Lost"][0],
                     duplicates=s["duplicates"][0]))
fo = pd.DataFrame(rows)
fo["both_nodes_closed"] = fo.publishers_disconnected > 600
fo.round(3).to_csv(os.path.join(OUT, "failover_board_trials.csv"), index=False)
ok = fo[~fo.both_nodes_closed]
ok.groupby(["mode", "qos"]).agg(trials=("trial", "count"), publishers_reconnect_median_s=("publishers_reconnect_median_s", "median"),
    subscriber_reconnect_median_s=("subscriber_reconnect_s", "median"), lost_mean=("lost", "mean"),
    lost_s_of_traffic=("lost", lambda x: x.mean() / 500), duplicates=("duplicates", "sum")).round(2).to_csv(
    os.path.join(OUT, "failover_board_summary.csv"))
print("wrote", sorted(os.listdir(OUT)))
