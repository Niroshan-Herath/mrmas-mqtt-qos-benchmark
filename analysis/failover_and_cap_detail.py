#!/usr/bin/env python3
"""Details behind two statements of Section IV-I:

1. Board failover (results/board-diag/failover_fix and results/board/failover): per-trial reconnection
   times of the 33 trials reported (the Zero 2W's 18 stops of the first campaign and the Zero 3's 15
   stops with the open-file limit raised), the stopping node's shutdown time, the once-per-trial stall
   of the PC running the clients (publishers' writes behind schedule), TCP retransmissions on the
   surviving board, and when the lost messages were sent.
2. Emulated node with and without the CPU cap (results/emulated-capped, results/emulated): QoS 1/2
   burst loss per run, the broker's acknowledgement times and the subscriber's delivery rate, and a
   Mann-Whitney test of capped against uncapped loss.

Usage:  python3 analysis/failover_and_cap_detail.py results analysis/tables
Needs the per-message files (pub.csv.gz, recv.csv.gz) of the Zenodo archives unpacked into the
repository root, and analysis/tables/board_extras/failover_board_trials.csv (board_extras.py).
Requires numpy, pandas and scipy.
"""
import glob, json, os, sys
import numpy as np, pandas as pd
from scipy import stats

RES, TAB = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
OUT_B, OUT_E = os.path.join(TAB, "board_diag"), os.path.join(TAB, "emulated_capped")
os.makedirs(OUT_B, exist_ok=True); os.makedirs(OUT_E, exist_ok=True)
SURVIVOR = "192.168.1.20"   # the Zero 2W; the Zero 3 (192.168.1.14) is the node stopped in failover_fix


def sampler(path):
    rows = [json.loads(l) for l in open(path) if l.strip()]
    out = []
    for a, b in zip(rows[:-1], rows[1:]):
        out.append(dict(t=b["t"], retrans=b["tcp"]["RetransSegs"] - a["tcp"]["RetransSegs"]))
    return pd.DataFrame(out)


# ---- 1. board failover with the open-file limit raised
rows, lost_rows = [], []
for d in sorted(glob.glob(os.path.join(RES, "board-diag", "failover_fix", "*", "t*"))):
    r = os.path.join(d, "run")
    if not os.path.exists(os.path.join(r, "pub.csv.gz")):
        continue
    arm, trial = d.split(os.sep)[-2:]
    meta = json.load(open(os.path.join(r, "meta.json"))); st = meta["stop"]; t0 = st["issued_ns"]
    ev = pd.read_csv(os.path.join(r, "events.csv")); pe = ev[~ev.client.str.startswith("sub-")]
    rec = pe[(pe.event == "reconnected") & (pe.t_ns >= t0)].groupby("client").t_ns.min()
    srec = ev[ev.client.str.startswith("sub-") & (ev.event == "reconnected") & (ev.t_ns >= t0)].t_ns.min()
    pub = pd.read_csv(os.path.join(r, "pub.csv.gz"))
    recv = pd.read_csv(os.path.join(r, "recv.csv.gz")).drop_duplicates(["pub", "seq"])
    m = pub.merge(recv[["pub", "seq", "recv_ns"]], on=["pub", "seq"], how="left")
    lag = (pub.write_ns - pub.app_ns) / 1e9; tsched = (pub.app_ns - t0) / 1e9
    # the stall: scheduled times whose write was more than 1 s late, outside the reconnection window
    stall = tsched[(lag > 1.0) & ~((tsched > -0.5) & (tsched < 5))]
    r0, r1 = (int(x) for x in st["remote_ns"])
    smp = sampler(os.path.join(d, f"sampler_fdiag_{arm}_{trial}_{SURVIVOR.replace('.', '_')}.jsonl"))
    smp["s"] = smp.t - t0 / 1e9
    lost = m[m.recv_ns.isna()]
    rows.append(dict(arm=arm, trial=trial, qos=int(arm[-1]), sub_on_stopped=bool(st.get("sub_on_stopped")),
                     publishers_reconnect_median_s=(rec.median() - t0) / 1e9,
                     subscriber_reconnect_s=(srec - t0) / 1e9 if pd.notna(srec) else np.nan,
                     stopping_node_shutdown_s=(r1 - r0) / 1e9,
                     stop_issued_late_s=st["issued_ns"] / 1e9 - st["planned"],
                     pc_stall_max_lag_s=lag.max(),
                     pc_stall_at_s=float(np.floor(stall.min())) if len(stall) else np.nan,
                     survivor_retrans_8s_before_to_21s_after=int(smp[(smp.s >= -8) & (smp.s < 21)].retrans.sum()),
                     sent=len(m), lost=len(lost),
                     lost_first_sent_s=(lost.app_ns.min() - t0) / 1e9 if len(lost) else np.nan,
                     lost_last_sent_s=(lost.app_ns.max() - t0) / 1e9 if len(lost) else np.nan))
    for s, n in ((lost.app_ns - t0) // 1_000_000_000).value_counts().sort_index().items():
        lost_rows.append(dict(arm=arm, trial=trial, sent_second_after_stop=int(s), lost=int(n)))
fx = pd.DataFrame(rows)
fx.round(3).to_csv(os.path.join(OUT_B, "failover_fix_detail.csv"), index=False)
pd.DataFrame(lost_rows).to_csv(os.path.join(OUT_B, "failover_fix_lost_by_send_second.csv"), index=False)

# the 33 trials reported: the Zero 2W's stops of the first campaign, and the Zero 3's with the limit raised
fo = pd.read_csv(os.path.join(TAB, "board_extras", "failover_board_trials.csv"))
z2 = fo[fo.stopped_node == "emqx@192.168.1.20"].assign(source="first campaign, Zero 2W stopped",
                                                         sub_on_stopped=lambda x: x["mode"] == "paced_sub")
allv = pd.concat([z2[["source", "qos", "trial", "sub_on_stopped", "publishers_reconnect_median_s",
                      "subscriber_reconnect_s", "lost"]],
                  fx.assign(source="limit raised, Zero 3 stopped")[["source", "qos", "trial", "sub_on_stopped",
                      "publishers_reconnect_median_s", "subscriber_reconnect_s", "lost"]]])
allv.round(3).to_csv(os.path.join(OUT_B, "failover_reported_trials.csv"), index=False)
with open(os.path.join(OUT_B, "failover_reported_summary.txt"), "w") as f:
    v = allv.publishers_reconnect_median_s
    f.write(f"trials {len(allv)}; per-trial publisher reconnection median: median {v.median():.2f} s, "
            f"range {v.min():.2f}-{v.max():.2f} s; within 1.4-1.75 s: {int(((v >= 1.35) & (v < 1.75)).sum())}\n")
    for q in (0, 1, 2):
        a = allv[(allv.qos == q) & ~allv.sub_on_stopped].publishers_reconnect_median_s
        f.write(f"QoS {q}, subscriber on the surviving node: median of per-trial medians {a.median():.2f} s ({len(a)} trials)\n")
    s = allv[allv.sub_on_stopped]
    f.write(f"subscriber's node stopped: subscriber reconnected after {s.subscriber_reconnect_s.min():.2f}-"
            f"{s.subscriber_reconnect_s.max():.2f} s; lost {int(s.lost.min())}-{int(s.lost.max())}\n")
    f.write("correlation of reconnection median with the stopping node's shutdown time (limit raised): "
            f"r = {np.corrcoef(fx.publishers_reconnect_median_s, fx.stopping_node_shutdown_s)[0, 1]:.2f}\n")

# ---- 2. emulated burst with and without the CPU cap


def burst(root, q):
    out = []
    for d in sorted(glob.glob(os.path.join(root, "burst", "default", f"q{q}", "r*"))):
        if not os.path.exists(os.path.join(d, "pub.csv.gz")):
            continue
        rel = json.load(open(os.path.join(d, "summary.json")))["release_ns"]
        p = pd.read_csv(os.path.join(d, "pub.csv.gz"))
        rv = pd.read_csv(os.path.join(d, "recv.csv.gz")).drop_duplicates(["pub", "seq"])
        a = (p[p.ack_ns > 0].ack_ns - rel) / 1e9; t = (rv.recv_ns - rel) / 1e9
        q10, q90 = t.quantile([0.1, 0.9])
        out.append(dict(run=os.path.basename(d), sent=len(p), lost_pct=100 * (len(p) - len(rv)) / len(p),
                        ack_median_s=a.median(), ack_p99_s=a.quantile(0.99),
                        delivery_rate_msg_s=((t >= q10) & (t <= q90)).sum() / (q90 - q10)))
    return pd.DataFrame(out)


rows, summ = [], []
for q in (1, 2):
    c = burst(os.path.join(RES, "emulated-capped"), q).assign(cap="capped", qos=q)
    u = burst(os.path.join(RES, "emulated"), q).assign(cap="uncapped", qos=q)
    rows += [c, u]
    if len(c) and len(u):
        mw = stats.mannwhitneyu(c.lost_pct, u.lost_pct, alternative="two-sided")
        summ.append(dict(qos=q, runs_capped=len(c), runs_uncapped=len(u),
                         lost_mean_capped=c.lost_pct.mean(), lost_mean_uncapped=u.lost_pct.mean(),
                         lost_range_capped=f"{c.lost_pct.min():.1f}-{c.lost_pct.max():.1f}",
                         lost_range_uncapped=f"{u.lost_pct.min():.1f}-{u.lost_pct.max():.1f}",
                         mannwhitney_p=mw.pvalue,
                         ack_median_capped=c.ack_median_s.median(), ack_median_uncapped=u.ack_median_s.median(),
                         delivery_rate_capped=c.delivery_rate_msg_s.median(),
                         delivery_rate_uncapped=u.delivery_rate_msg_s.median()))
pd.concat(rows).round(4).to_csv(os.path.join(OUT_E, "burst_cap_vs_uncapped_runs.csv"), index=False)
pd.DataFrame(summ).round(3).to_csv(os.path.join(OUT_E, "burst_cap_vs_uncapped_summary.csv"), index=False)
print("wrote", OUT_B, OUT_E)
