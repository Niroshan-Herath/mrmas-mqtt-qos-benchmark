#!/usr/bin/env python3
"""Tables of the follow-up board runs of 18 Dec 2026 (results/board-diag): CoreMark, the containers'
open-file limits, the re-implemented Python burst of the preliminary measurements, the mqbench burst
generated on the PC, and the two-board failover diagnostics and the trials with the limit raised.

Usage:  python3 analysis/board_diag.py results/board-diag analysis/tables/board_diag

The Python-burst and failover tables need the per-message files (pub.csv.gz, recv.csv.gz) of
board-diag-per-message.zip on Zenodo unpacked into the repository root. Requires numpy and pandas.
"""
import collections, csv, glob, gzip, json, os, re, sys
import numpy as np, pandas as pd

RES, OUT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
os.makedirs(OUT, exist_ok=True)


def opener(path):
    """Open a file that may have been gzipped for the repository (emqx_*.log, snapshot_*.json)."""
    if os.path.exists(path):
        return open(path, errors="replace")
    return gzip.open(path + ".gz", "rt", errors="replace")


def dmetric(meta, k):
    a, b = meta.get("metrics_after") or {}, meta.get("metrics_before") or {}
    return a.get(k, 0) - b.get(k, 0) if isinstance(a.get(k, 0), int) and isinstance(b.get(k, 0), int) else np.nan


# ---- 1. CoreMark
rows = []
for f in sorted(glob.glob(os.path.join(RES, "coremark", "*.txt"))):
    host = os.path.basename(f)[:-4]
    txt = open(f).read()
    model = re.search(r"Model name:\s*(.*)", txt)
    for m in re.finditer(r"#### run (t\d) (\d+)\n(.*?)(?=#### run|==== temp_after|\Z)", txt, re.S):
        it = re.search(r"Iterations/Sec\s*:\s*([\d.]+)", m.group(3))
        freq = re.search(r"==== freq_mid\n([\d\n]+)", m.group(3))
        rows.append(dict(host=host, cpu=model.group(1).strip() if model else "", threads=int(m.group(1)[1:]),
                         run=int(m.group(2)), iterations_per_s=float(it.group(1)) if it else np.nan,
                         validated="Correct operation validated" in m.group(3),
                         freq_mid_khz=max([int(x) for x in freq.group(1).split()] or [0]) if freq else np.nan))
cm = pd.DataFrame(rows)
cm.to_csv(os.path.join(OUT, "coremark_runs.csv"), index=False)
print(cm.groupby(["host", "threads"]).iterations_per_s.agg(["count", "median", "min", "max"]).round(0))

# ---- 2. open-file limits and Docker versions
rows = []
for f in sorted(glob.glob(os.path.join(RES, "limits", "*.txt"))):
    t = open(f).read()
    c = re.search(r"==== container\n(\S+)\n(\S+)", t)
    rows.append(dict(board=os.path.basename(f)[:-4], docker=(re.search(r"server (\S+)", t) or [None, ""])[1],
                     containerd=(re.search(r"containerd \S+ (v?[\d.]+)", t) or [None, ""])[1],
                     container_nofile_soft=c.group(1) if c else "", container_nofile_hard=c.group(2) if c else ""))
pd.DataFrame(rows).to_csv(os.path.join(OUT, "container_limits.csv"), index=False)
print(pd.DataFrame(rows).to_string(index=False))

# ---- 3. the preliminary measurements' Python burst, re-implemented (pyburst.py)
rows = []
for d in sorted(glob.glob(os.path.join(RES, "pyburst", "*", "q*", "r*"))):
    try:
        ps = json.load(open(os.path.join(d, "pub_summary.json")))
        ss = json.load(open(os.path.join(d, "sub_summary.json")))
        meta = json.load(open(os.path.join(d, "meta.json")))
    except (OSError, ValueError):
        continue
    r = dict(arm=d.split(os.sep)[-3], qos=int(d.split(os.sep)[-2][1:]), run=d.split(os.sep)[-1], sent=ps["sent"],
             acked=ps["onpublish"], broker_received=dmetric(meta, "messages.received"),
             queue_full=dmetric(meta, "delivery.dropped.queue_full"), unique=ss["unique"], duplicates=ss["duplicates"],
             lost=ps["sent"] - ss["unique"], loss_pct=100.0 * (ps["sent"] - ss["unique"]) / ps["sent"],
             publish_duration_s=ps["duration_s"], connack_missing=ps["connack_missing"],
             subscriber_disconnects=len(ss.get("disconnects", [])) - 1, pub_host=ps.get("host"), sub_host=ss.get("host"))
    p = os.path.join(d, "pub.csv.gz")
    if os.path.exists(p):
        calls = pd.read_csv(p, usecols=["t_call_ns"]).t_call_ns.values
        b = np.bincount(((calls - ps["t0_ns"]) // 100_000_000).astype(int))
        r.update(calls_span_s=(calls.max() - calls.min()) / 1e9, peak_per_100ms=int(b.max()))
    rows.append(r)
pb = pd.DataFrame(rows)
pb.to_csv(os.path.join(OUT, "pyburst_runs.csv"), index=False)
pbs = pb.groupby(["arm", "qos"]).agg(runs=("run", "count"), sent_min=("sent", "min"), sent_max=("sent", "max"),
                                     loss_pct_min=("loss_pct", "min"), loss_pct_median=("loss_pct", "median"),
                                     loss_pct_max=("loss_pct", "max"), lost=("lost", "sum"), queue_full=("queue_full", "sum"))
pbs.round(2).to_csv(os.path.join(OUT, "pyburst_summary.csv"))
print(pbs.round(2))

# ---- 4. the mqbench burst generated on the PC
rows = []
for d in sorted(glob.glob(os.path.join(RES, "burst_pc", "default", "q*", "r*"))):
    s = json.load(open(os.path.join(d, "summary.json"))); meta = json.load(open(os.path.join(d, "meta.json")))
    w = s["workloads"][0]
    rows.append(dict(qos=int(d.split(os.sep)[-2][1:]), run=d.split(os.sep)[-1], sent=w["Sent"], unique=w["UniqueRecv"][0],
                     lost=w["Lost"][0], loss_pct=100.0 * w["Lost"][0] / w["Sent"], queue_full=dmetric(meta, "delivery.dropped.queue_full")))
bp = pd.DataFrame(rows)
bp.to_csv(os.path.join(OUT, "burst_pc_runs.csv"), index=False)
print(bp.groupby("qos").loss_pct.agg(["count", "min", "median", "max"]).round(1))

# ---- 5. two-board failover: diagnostics (EMQX logs) and trials with the open-file limit raised
EMFILE = re.compile(r"EMFILE|emfile")
rows = []
for phase in ("failover_diag", "failover_fix"):
    for d in sorted(glob.glob(os.path.join(RES, phase, "*", "t*"))):
        rd = os.path.join(d, "run")
        if not os.path.exists(os.path.join(rd, "summary.json")):
            continue
        meta = json.load(open(os.path.join(rd, "meta.json")))
        stp = meta["stop"]; t0 = stp["issued_ns"]
        cl = json.load(open(os.path.join(d, "cluster.json")))
        ev = pd.read_csv(os.path.join(rd, "events.csv"))
        pubs = ev[~ev.client.str.startswith("sub-")]
        disc = pubs[(pubs.event == "disconnect") & (pubs.t_ns >= t0)].groupby("client").t_ns.min()
        rec = pubs[(pubs.event == "reconnected") & (pubs.t_ns >= t0)].groupby("client").t_ns.min()
        last_d = pubs[pubs.event == "disconnect"].groupby("client").t_ns.max()
        last_r = pubs[pubs.event == "reconnected"].groupby("client").t_ns.max().reindex(last_d.index).fillna(0)
        srec = ev[ev.client.str.startswith("sub-") & (ev.event == "reconnected") & (ev.t_ns >= t0)].t_ns.min()
        errs = pubs[pubs.event.str.startswith("connect_err:")].event.str.replace(r"\d+\.\d+\.\d+\.\d+:\d+", "ADDR", regex=True)
        w = json.load(open(os.path.join(rd, "summary.json")))["workloads"][0]
        target = stp["target"].split("@")[1]
        survivor = [h for h in cl["nodes"] if h != target][0]
        log = opener(os.path.join(d, f"emqx_{survivor}.log")).read()
        state = open(os.path.join(d, f"state_{survivor}.txt")).read()
        st = re.search(r"(\{.*\}) restarts=(\d+)", state)
        st = json.loads(st.group(1)) if st else {}
        drops = {}
        snap = os.path.join(d, "snapshot_end.json")
        if os.path.exists(snap) or os.path.exists(snap + ".gz"):
            sn = json.load(opener(snap))
            for m in (sn["nodes"].get(survivor, {}).get("metrics") or []):
                if isinstance(m, dict) and m.get("node", "").endswith(survivor):
                    drops = {k: m.get(k) for k in ("delivery.dropped.queue_full", "messages.dropped.no_subscribers")}
        lbn = 0
        for line in open(os.path.join(d, "lb.log")):
            p = line.split()
            if len(p) >= 7 and p[1] == "close" and int(p[6]) == 0 and int(p[0]) > t0:
                lbn += 1
        rows.append(dict(phase=phase, arm=os.path.basename(os.path.dirname(d)), trial=os.path.basename(d),
                         qos=meta.get("qos", int(re.search(r"q(\d)", os.path.basename(os.path.dirname(d))).group(1))),
                         stop=cl.get("stop_how"), container_nofile=json.dumps(cl.get("container_nofile", "")),
                         extra_env=json.dumps(cl.get("extra_env", {})), stopped=target, survivor=survivor,
                         sub_on_stopped=stp.get("sub_on_stopped", stp.get("sub_node", "").endswith(target)),
                         publishers_disconnected=len(disc), publishers_reconnected=len(rec),
                         publishers_not_reconnected=int((last_r < last_d).sum()),
                         publishers_reconnect_median_s=(rec.median() - t0) / 1e9 if len(rec) else np.nan,
                         subscriber_reconnect_s=(srec - t0) / 1e9 if pd.notna(srec) else np.nan,
                         connect_err=json.dumps(dict(collections.Counter(errs).most_common(3))),
                         connections_without_reply=lbn, sent=w["Sent"], lost=w["Lost"][0],
                         survivor_status=st.get("Status"), survivor_exit_code=st.get("ExitCode"),
                         survivor_oom_killed=st.get("OOMKilled"), survivor_emfile_lines=len(EMFILE.findall(log)),
                         survivor_mnesia_fatal=log.count("mnesia_fatal"),
                         survivor_queue_full=drops.get("delivery.dropped.queue_full"),
                         survivor_no_subscribers=drops.get("messages.dropped.no_subscribers")))
fo = pd.DataFrame(rows)
fo.round(3).to_csv(os.path.join(OUT, "failover_trials.csv"), index=False)
pd.set_option("display.width", 250)
print(fo[["phase", "arm", "trial", "stop", "stopped", "publishers_not_reconnected", "publishers_reconnect_median_s",
          "lost", "survivor_status", "survivor_exit_code", "survivor_emfile_lines", "survivor_mnesia_fatal",
          "survivor_queue_full"]].round(2).to_string(index=False))
print("wrote", sorted(os.listdir(OUT)))
