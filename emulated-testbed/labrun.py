#!/usr/bin/env python3
"""Run the revised experiments on the emulated edge node (this VM).

Broker under test: CPU 1 only and 4 GB (cgroups 'edge'). Clients, the
802.11 channel emulator and captures: CPU 0 (cgroups 'clients').
Results: RES/<phase>/<cell>/q<qos>/r<rep>/{summary,meta,run}.json (+raw logs)
usage: labrun.py PHASE [PHASE ...]
"""
import json, os, random, shutil, subprocess, sys, threading, time, urllib.request, base64, zlib

EMU = os.path.dirname(os.path.abspath(__file__))
RES = os.environ.get("RES", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results", "emulated"))
MQB = "/opt/mqbench"
API = "http://127.0.0.1:18083/api/v5/"
AUTH = "Basic " + base64.b64encode(b"mqbench:mqbench-secret").decode()
EMU_PORT = 2883
WIFI = {"wifi": "", "wifi_bg": "-bg 25", "wifi_fer": "-fer 0.1"}

def log(m):
    line = time.strftime("%H:%M:%S ") + m
    print(line, flush=True)
    with open(os.path.join(RES, "run.log"), "a") as f:
        f.write(line + "\n")

def sh(cmd, timeout=600):
    return subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)

def state():
    try:
        return set(json.load(open(os.path.join(RES, "state.json"))))
    except Exception:
        return set()

def mark(k):
    s = state(); s.add(k)
    json.dump(sorted(s), open(os.path.join(RES, "state.json"), "w"))

# ------------------------------------------------------------- broker / channel
class Broker:
    kind = None
    def start(self, kind="emqx", limits="default"):
        r = sh(f"{EMU}/broker.sh start {kind} {limits}", timeout=300)
        self.kind, self.limits = kind, limits
        if kind == "emqx":
            for _ in range(30):
                if "messages.received" in json.dumps(self.metrics()):
                    break
                time.sleep(1)
    def metrics(self):
        if self.kind != "emqx":
            return {}
        try:
            req = urllib.request.Request(API + "metrics?aggregate=true", headers={"Authorization": AUTH})
            with urllib.request.urlopen(req, timeout=10) as r:
                d = json.load(r)
                return d if isinstance(d, dict) else d[0]
        except Exception as e:
            return {"error": str(e)}
    def stop(self):
        sh(f"{EMU}/broker.sh stop")

def channel(cond, extra=""):
    """(Re)start the 802.11 channel emulator; returns the address clients use."""
    subprocess.run(["pkill", "-9", "-x", "wlanemu"])
    for _ in range(50):
        if subprocess.run(["pgrep", "-x", "wlanemu"], capture_output=True).returncode != 0:
            break
        time.sleep(0.1)
    if cond == "direct":
        return "127.0.0.1:1883"
    args = WIFI[cond] + " " + extra
    # note: the emulator releases the sockets of closed connections late, so two consecutive
    # 5000-publisher runs can exhaust its 20000 descriptors; such runs fail to connect and are repeated
    subprocess.Popen(f"nohup {EMU}/incg.sh /opt/wlanemu -listen 127.0.0.1:{EMU_PORT} {args} -stats {RES}/_wlanstats.json "
                     f"> /tmp/wlanemu.log 2>&1 &", shell=True)
    import socket
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", EMU_PORT), timeout=0.5).close()
            break
        except OSError:
            time.sleep(0.1)
    return f"127.0.0.1:{EMU_PORT}"

# ------------------------------------------------------------- sampler
CG = {"cpu_edge": "/sys/fs/cgroup/cpuacct/edge/cpuacct.usage", "cpu_clients": "/sys/fs/cgroup/cpuacct/clients/cpuacct.usage",
      "mem": "/sys/fs/cgroup/memory/edge/memory.usage_in_bytes", "stat": "/sys/fs/cgroup/memory/edge/memory.stat"}

class Sampler(threading.Thread):
    """1-s samples in the same JSON-lines format as the kit's sampler.py."""
    def __init__(self, path):
        super().__init__(daemon=True); self.path, self.stop_ = path, False
    def run(self):
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        with open(self.path, "a") as f:
            nxt = time.time()
            while not self.stop_:
                try:
                    cpu = [int(x) for x in open("/proc/stat").readline().split()[1:]]
                    st = dict(l.split() for l in open(CG["stat"]))
                    s = {"t": time.time(), "cpu": [sum(cpu) - cpu[3] - cpu[4], sum(cpu)], "ncpu": 1,
                         "load": [float(x) for x in open("/proc/loadavg").read().split()[:3]],
                         "mem": [4 * 1024 * 1024, 4 * 1024 * 1024 - int(open(CG["mem"]).read()) // 1024],
                         "ctr": {"mqb-broker": [int(open(CG["cpu_edge"]).read()) // 1000, int(open(CG["mem"]).read()),
                                                int(st.get("total_inactive_file", 0))],
                                 "clients": [int(open(CG["cpu_clients"]).read()) // 1000, 0, 0]},
                         "proc": {}}
                    f.write(json.dumps(s) + "\n"); f.flush()
                except Exception:
                    pass
                nxt += 1
                time.sleep(max(0, nxt - time.time()))

# ------------------------------------------------------------- one run
def run(key, cfg, broker, events=None, extra_meta=None, hooks=None):
    if key in state():
        return None
    out = os.path.join(RES, key)
    shutil.rmtree(out, ignore_errors=True); os.makedirs(out)
    cfg.setdefault("client_inflight", 20); cfg.setdefault("payload", 19); cfg.setdefault("late_s", 5)
    cfg.setdefault("connect_rate", 200); cfg.setdefault("subscribers", 1); cfg.setdefault("clean_session", True)
    cfg["out_dir"] = out
    cfg["run_id"] = key.replace("/", "")[-30:] + format(random.getrandbits(20), "05x")
    json.dump(cfg, open(os.path.join(out, "run.json"), "w"), indent=1)
    meta = {"key": key, "started": time.time(), "clock": {"offset_ms": 0.0, "bound_ms": 0.0},
            "broker_kind": broker.kind, "broker_limits": getattr(broker, "limits", None)}
    meta.update(extra_meta or {})
    if WAIT_IDLE and broker.kind == "emqx":
        # large-population runs: wait until the previous run's connections are gone
        t_idle = time.time()
        for _ in range(240):
            try:
                req = urllib.request.Request(API + "stats?aggregate=true", headers={"Authorization": AUTH})
                with urllib.request.urlopen(req, timeout=10) as r:
                    st = json.load(r); st = st if isinstance(st, dict) else st[0]
                if st.get("connections.count", 0) == 0 and st.get("live_connections.count", 0) == 0:
                    break
            except Exception:
                pass
            time.sleep(0.5)
        meta_idle_s = time.time() - t_idle
    else:
        meta_idle_s = None
    meta["idle_wait_s"] = meta_idle_s
    meta["metrics_before"] = broker.metrics()
    meta["cg_before"] = {k: int(open(v).read()) for k, v in CG.items() if k != "stat"}
    if hooks and "pre" in hooks:
        hooks["pre"](meta, cfg)
    p = subprocess.Popen([f"{EMU}/incg.sh", MQB, "run", "-config", os.path.join(out, "run.json")],
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    ev = []
    for line in p.stdout:
        if line.startswith("EVENT"):
            e = line.split()[1:]; ev.append(e)
            if events:
                events(e, meta, cfg)
    err = p.stderr.read(); p.wait()
    if hooks and "post" in hooks:
        hooks["post"](meta, cfg)
    meta.update({"events": ev, "metrics_after": broker.metrics(), "finished": time.time(), "returncode": p.returncode,
                 "stderr": err[-3000:], "cg_after": {k: int(open(v).read()) for k, v in CG.items() if k != "stat"}})
    try:
        meta["channel"] = json.load(open(f"{RES}/_wlanstats.json"))
    except Exception:
        pass
    json.dump(meta, open(os.path.join(out, "meta.json"), "w"), indent=1)
    if p.returncode != 0:
        log(f"  FAILED {key}: {err.strip()[-200:]}")
        return None
    s = json.load(open(os.path.join(out, "summary.json")))
    w = s["workloads"][0]; l = w["Latency"][0]
    dq = (meta["metrics_after"].get("delivery.dropped.queue_full", 0) or 0) - (meta["metrics_before"].get("delivery.dropped.queue_full", 0) or 0)
    log(f"  {key}: sent {w['Sent']} recv {w['UniqueRecv'][0]} lost {w['Lost'][0]} qfull {dq} "
        f"p50 {l.get('p50', float('nan')):.2f} p99 {l.get('p99', float('nan')):.2f} ms cliCPU {s['client_host_cpu_pct']:.0f}%")
    mark(key)
    return s

def paced(n, rate, warm, dur, total=0, payload=None, start=0.0):
    w = {"name": "paced", "type": "paced", "publishers": n, "rate": rate, "warmup_s": warm, "duration_s": dur, "start_s": start}
    if total: w["total"] = total
    if payload: w["payload"] = payload
    return w

WAIT_IDLE = False
BURST = {"name": "burst", "type": "burst", "publishers": 1001, "per_publisher": 10, "interval_s": 0.1}
DRAIN = 15

def cfgq(addr, q, wl, **kw):
    d = {"broker": addr, "qos": q, "drain_s": DRAIN, "early_exit": True, "raw_logs": False, "workloads": wl}
    d.update(kw); return d

def order(tag):
    q = [0, 1, 2]; random.Random(zlib.crc32(tag.encode())).shuffle(q); return q

def sweep(phase, cells, reps, mk, kind="emqx", limits="default", cond="wifi", channel_extra=""):
    b = Broker()
    for rep in range(1, reps + 1):
        keys = [f"{phase}/{c}/q{q}/r{rep}" for c, _ in cells for q in (0, 1, 2)]
        if all(k in state() for k in keys):
            continue
        log(f"{phase} rep {rep}/{reps} ({kind}, {limits}, {cond})")
        b.start(kind, limits)
        addr = channel(cond, channel_extra)
        smp = Sampler(os.path.join(RES, phase, "_sampler", f"sampler_r{rep}.jsonl")); smp.start()
        try:
            for c, par in cells:
                for q in order(f"{phase}/{c}/{rep}"):
                    run(f"{phase}/{c}/q{q}/r{rep}", mk(addr, par, q), b)
                    time.sleep(2)
        finally:
            smp.stop_ = True
    b.stop()

# ------------------------------------------------------------- phases
def ph_baseline():
    sweep("baseline", [("low", None)], 10, lambda a, _, q: cfgq(a, q, [paced(1, 100, 0, 0, total=100)], raw_logs=True))
def ph_burst():
    sweep("burst", [("default", None)], 20, lambda a, _, q: cfgq(a, q, [dict(BURST)], raw_logs=True))
def ph_burst_raised():
    sweep("burst_raised", [("raised", None)], 20, lambda a, _, q: cfgq(a, q, [dict(BURST)], raw_logs=True), limits="raised")
def ph_paced_burst():
    sweep("paced_burst", [("spread10s", None)], 10, lambda a, _, q: cfgq(a, q, [paced(1001, 1001, 0, 10, total=10010)], raw_logs=True))
def ph_rate():
    sweep("rate", [(f"R{r}", r) for r in (500, 1000, 2000, 4000, 8000, 16000)], 5,
          lambda a, r, q: cfgq(a, q, [paced(100, r, 5, 20)], raw_logs=r <= 4000))
def ph_pubs():
    sweep("pubs", [(f"N{n}", n) for n in (10, 100, 250, 500, 1001)], 3, lambda a, n, q: cfgq(a, q, [paced(n, 2000, 5, 20)]))
def ph_pubs_large():
    # added for the resubmission: 2500 and 5000 publishers (Reviewer 3 asked for up to ~5000),
    # with the 1001-publisher cell repeated in the same session as a control; each run waits
    # until the broker holds no connection from the previous run
    global WAIT_IDLE
    WAIT_IDLE = True
    sweep("pubs_large", [(f"N{n}", n) for n in (1001, 2500, 5000)], 3, lambda a, n, q: cfgq(a, q, [paced(n, 2000, 5, 20)]))
def ph_payload_sweep():
    sweep("payload_sweep", [(f"B{b}", b) for b in (19, 256, 1024, 4096)], 3,
          lambda a, b, q: cfgq(a, q, [paced(100, 2000, 5, 20, payload=b)], payload=b))
def ph_fanout():
    v = [("sub1", (1, "")), ("sub2", (2, "")), ("sub4", (4, "")), ("shared4", (4, "g"))]
    sweep("fanout", v, 3, lambda a, p, q: cfgq(a, q, [paced(100, 1000, 5, 20)], subscribers=p[0], shared_group=p[1]))
def ph_network():
    for cond in ("direct", "wifi", "wifi_bg", "wifi_fer"):
        sweep(f"network/{cond}", [("R1000", 1000)], 3, lambda a, r, q: cfgq(a, q, [paced(100, r, 5, 20)], raw_logs=True), cond=cond)
def ph_brokers():
    for kind in ("mosquitto", "nanomq"):
        cells = [(f"R{r}", r) for r in (1000, 4000, 16000)] + [("burst", 0)]
        sweep(f"brokers/{kind}", cells, 3, lambda a, r, q: cfgq(a, q, [dict(BURST)] if r == 0 else [paced(100, r, 5, 20)]), kind=kind)
def ph_etsi_load():
    sweep("etsi_load", [("R2000", 2000)], 2, lambda a, r, q: cfgq(a, q, [paced(100, r, 10, 600)]))


# ------------------------------------------------------------- decomposition
def ph_decomp():
    """Capture on the loopback interface: the client side of every connection is
    port 2883 (clients <-> channel emulator) and the broker side port 1883
    (emulator <-> broker), so one capture gives all four instants."""
    cells = [(f"R{r}", r) for r in (500, 2000, 8000)] + [("burst", 0)]
    b = Broker()
    for rep in range(1, 4):
        keys = [f"decomp/{c}/q{q}/r{rep}" for c, _ in cells for q in (0, 1, 2)]
        if all(k in state() for k in keys):
            continue
        log(f"decomp rep {rep}")
        b.start("emqx")
        addr = channel("wifi")
        for c, r in cells:
            for q in order(f"decomp/{c}/{rep}"):
                key = f"decomp/{c}/q{q}/r{rep}"
                wl = [dict(BURST)] if r == 0 else [paced(100, r, 5, 15)]
                pcap = f"/tmp/cap_{rep}_{c}_{q}.pcap"
                cap = {}
                def pre(meta, cfg, pcap=pcap, cap=cap):
                    cap["p"] = subprocess.Popen(f"exec {EMU}/incg.sh tcpdump -i lo -s 0 -B 65536 --time-stamp-precision=nano "
                                                f"-w {pcap} 'tcp port 1883 or tcp port 2883'", shell=True,
                                                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                    time.sleep(1.5)
                def post(meta, cfg, cap=cap):
                    time.sleep(1)
                    cap["p"].send_signal(2)
                    try:
                        meta["tcpdump"] = cap["p"].communicate(timeout=30)[1].decode()[-400:]
                    except Exception:
                        pass
                s_ = run(key, cfgq(addr, q, wl, raw_logs=True), b, hooks={"pre": pre, "post": post})
                if s_ is not None:
                    d = os.path.join(RES, key)
                    os.symlink(pcap, os.path.join(d, "client.pcap")); os.symlink(pcap, os.path.join(d, "broker.pcap"))
                    r_ = sh(f"python3 {os.path.join(os.path.dirname(os.path.abspath(__file__)), 'decompose.py')} {d} 127.0.0.1 2883 1883", timeout=1800)
                    log("    decompose: " + (r_.stdout.strip().splitlines() or [r_.stderr[-200:]])[-1])
                    for f in ("client.pcap", "broker.pcap"):
                        os.remove(os.path.join(d, f))
                    os.remove(pcap)
                time.sleep(2)
    b.stop()

# ------------------------------------------------------------- failover
def node_pid(n):
    r = sh(f"pgrep -f '/opt/emqx{n}/erts' | head -1")
    return r.stdout.strip()

def api(path, port=18083):
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/v5/{path}", headers={"Authorization": AUTH})
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.load(r)

def cluster_ok():
    for port in (18083, 18084):
        try:
            return len([n for n in api("nodes", port) if n.get("node_status") == "running"]) >= 2
        except Exception:
            continue
    return False

class Cluster(Broker):
    kind = "cluster"
    def metrics(self):
        out = {}
        for port in (18083, 18084):
            try:
                for nd in api("metrics", port):
                    for k, v in nd.items():
                        if isinstance(v, (int, float)):
                            out[k] = out.get(k, 0) + v
                return out
            except Exception:
                continue
        return out

def ph_failover():
    b = Cluster()
    sh(f"{EMU}/broker.sh cluster", timeout=300)
    addr = channel("wifi", "-target 127.0.0.1:1883,127.0.0.1:1884")
    for mode in ("between", "mid"):
        for q in (0, 1, 2):
            for t in range(1, 6):
                key = f"failover/{mode}/q{q}/t{t}"
                if key in state():
                    continue
                if not cluster_ok():
                    log("  restarting cluster")
                    sh(f"{EMU}/broker.sh cluster", timeout=300)
                    addr = channel("wifi", "-target 127.0.0.1:1883,127.0.0.1:1884")
                target = 1 + (t % 2)
                stop = {}
                def on_event(e, meta, cfg, mode=mode, target=target, stop=stop):
                    if e[0] != "burst" or stop:
                        return
                    bidx, tns = int(e[2]), int(e[3])
                    if mode == "between" and bidx == 0:
                        at = tns / 1e9 + 5.0
                    elif mode == "mid" and bidx == 1:
                        at = tns / 1e9 + 0.5
                    else:
                        return
                    stop["planned"] = at
                    def do():
                        time.sleep(max(0, at - time.time()))
                        try:
                            other = 18084 if target == 1 else 18083
                            c = api(f"clients/sub-{cfg['run_id']}-0", other)
                            stop["sub_node"] = c.get("node")
                        except Exception as ex:
                            stop["sub_node"] = None
                        pid = node_pid(target)
                        stop["target"] = f"emqx{target}@127.0.0.1"
                        stop["issued_ns"] = time.time_ns()
                        os.kill(int(pid), 15)          # SIGTERM, as docker stop sends
                        stop["returned_ns"] = time.time_ns()
                    threading.Thread(target=do, daemon=True).start()
                wl = [dict(BURST, bursts=3, gap_s=10)]
                cfg = cfgq(addr, q, wl, raw_logs=True, early_exit=False, clean_session=False, reconnect=True, drain_s=15)
                run(key, cfg, b, events=on_event, hooks={"post": lambda meta, cfg, stop=stop: meta.update({"stop": stop})})
                # bring the stopped node back and wait until the cluster has two running nodes
                sh(f"{EMU}/broker.sh node {target}")
                for _ in range(120):
                    if cluster_ok():
                        break
                    time.sleep(1)
                time.sleep(3)
    b.stop()

# ------------------------------------------------------------- co-location
HOG = r"""
import time, sys
duty = float(sys.argv[1]); period = 0.02
while True:
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < duty * period: pass
    time.sleep(max(0, (1 - duty) * period))
"""

def ph_coloc():
    open("/tmp/hog.py", "w").write(HOG)
    cells = [("paced", 1000), ("burst", 0)]
    for load in ("none", "half", "full"):
        phase = f"coloc/{load}"
        def pre_rep(load=load):
            sh("pkill -f /tmp/hog.py")
            if load != "none":
                duty = {"half": 0.5, "full": 1.0}[load]
                for i in range(2 if load == "full" else 1):
                    subprocess.Popen(f"nohup sh -c 'for c in /sys/fs/cgroup/memory/edge /sys/fs/cgroup/cpuset/edge; do echo $$ > $c/cgroup.procs; done; "
                                     f"exec python3 /tmp/hog.py {duty}' >/dev/null 2>&1 &", shell=True)
        b = Broker()
        for rep in range(1, 4):
            keys = [f"{phase}/{c}/q{q}/r{rep}" for c, _ in cells for q in (0, 1, 2)]
            if all(k in state() for k in keys):
                continue
            log(f"{phase} rep {rep}")
            sh("pkill -f /tmp/hog.py")
            b.start("emqx")
            pre_rep()
            addr = channel("wifi")
            smp = Sampler(os.path.join(RES, phase, "_sampler", f"sampler_r{rep}.jsonl")); smp.start()
            try:
                for c, r in cells:
                    for q in order(f"{phase}/{c}/{rep}"):
                        wl = [dict(BURST)] if r == 0 else [paced(100, r, 5, 20)]
                        run(f"{phase}/{c}/q{q}/r{rep}", cfgq(addr, q, wl, raw_logs=True), b, extra_meta={"colocated_load": load})
                        time.sleep(2)
            finally:
                smp.stop_ = True
                sh("pkill -f /tmp/hog.py")
        b.stop()

def ph_failover_sub():
    ph_failover_paced(sub_target=True)

def ph_failover_paced(sub_target=False):
    """Failover under steady load (1001 publishers at 1 msg/s each, 30 s), so
    that no subscriber-queue overflow mixes with the effect of the failure."""
    b = Cluster()
    sh(f"{EMU}/broker.sh cluster", timeout=300)
    addr = channel("wifi", "-target 127.0.0.1:1883,127.0.0.1:1884")
    for q in (0, 1, 2):
        for t in range(1, 7):
            key = f"failover/{'paced_sub' if sub_target else 'paced'}/q{q}/t{t}"
            if key in state():
                continue
            if not cluster_ok():
                sh(f"{EMU}/broker.sh cluster", timeout=300)
                addr = channel("wifi", "-target 127.0.0.1:1883,127.0.0.1:1884")
            target = 1 + (t % 2)
            stop = {}
            def on_event(e, meta, cfg, target=target, stop=stop):
                if e[0] != "release" or stop:
                    return
                at = int(e[1]) / 1e9 + 10.0
                stop["planned"] = at
                def do():
                    time.sleep(max(0, at - time.time()))
                    try:
                        c = api(f"clients/sub-{cfg['run_id']}-0", 18084 if target == 1 else 18083)
                        stop["sub_node"] = c.get("node")
                    except Exception:
                        stop["sub_node"] = None
                    tgt = target
                    if sub_target and stop.get("sub_node"):
                        tgt = int(stop["sub_node"][4])      # 'emqxN@...': stop the subscriber's node
                    else:
                        try:
                            c = api(f"clients/sub-{cfg['run_id']}-0", 18083)
                            stop["sub_node"] = c.get("node")
                            if sub_target:
                                tgt = int(c.get("node")[4])
                        except Exception:
                            pass
                    stop["stopped_n"] = tgt
                    pid = node_pid(tgt)
                    stop["target"] = f"emqx{tgt}@127.0.0.1"
                    stop["issued_ns"] = time.time_ns()
                    os.kill(int(pid), 15)
                    stop["returned_ns"] = time.time_ns()
                threading.Thread(target=do, daemon=True).start()
            cfg = cfgq(addr, q, [paced(1001, 1001, 0, 30)], raw_logs=True, early_exit=False,
                       clean_session=False, reconnect=True, drain_s=15)
            run(key, cfg, b, events=on_event, hooks={"post": lambda meta, cfg, stop=stop: meta.update({"stop": stop})})
            sh(f"{EMU}/broker.sh node {stop.get('stopped_n', target)}")
            for _ in range(120):
                if cluster_ok():
                    break
                time.sleep(1)
            time.sleep(3)
    b.stop()

PH = {k[3:]: v for k, v in globals().items() if k.startswith("ph_")}

if __name__ == "__main__":
    os.makedirs(RES, exist_ok=True)
    for ph in sys.argv[1:]:
        log(f"=== {ph}")
        try:
            PH[ph]()
        except Exception as e:
            import traceback
            log(f"phase {ph} aborted: {e!r}\n{traceback.format_exc()}")
    log("done: " + " ".join(sys.argv[1:]))
