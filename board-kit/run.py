#!/usr/bin/env python3
"""Experiment orchestrator for the revised IEEE Access manuscript.

Run on the CLIENT host (Khadas VIM4 #1). It drives the broker host(s) over
SSH, runs mqbench locally (publishers and subscribers on one clock), and
writes everything under RESULTS_DIR. Interrupted? Run the same command again:
finished runs are skipped.

  python3 run.py check            preflight + testbed description (5 min)
  python3 run.py all              every phase in order (about 20-24 h)
  python3 run.py PHASE [PHASE..]  selected phases (see PLAN below)
  python3 run.py package          zip the results for upload
  python3 run.py plan             print the plan and the time estimate

Python 3 standard library only.
"""
import base64, datetime, json, os, platform, random, re, shlex, shutil, socket
import subprocess, sys, threading, time, urllib.error, urllib.request, zipfile, zlib

KIT = os.path.dirname(os.path.abspath(__file__))

# ---------------------------------------------------------------- config
def load_env(path):
    cfg = {}
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            cfg[k.strip()] = v.split(" #")[0].strip().strip('"').strip("'")
    return cfg

C = load_env(os.path.join(KIT, "config.env"))
def cfg(k, d=""):
    return os.environ.get(k, C.get(k, d)) or d

BROKER_SSH = cfg("BROKER_SSH")
BROKER_HOST = cfg("BROKER_HOST") or BROKER_SSH.split("@")[-1]
NODE2_SSH = cfg("NODE2_SSH")
BG_SSH = cfg("BG_SSH")
CLIENT_WIFI = cfg("CLIENT_WIFI_IFACE", "wlan0")
CLIENT_ETH = cfg("CLIENT_ETH_IFACE", "eth0")
BROKER_WIFI = cfg("BROKER_WIFI_IFACE", "wlan0")
BROKER_ETH = cfg("BROKER_ETH_IFACE", "end0")
WIRED_CLIENT_IP = cfg("WIRED_CLIENT_IP", "10.77.0.10")
WIRED_BROKER_IP = cfg("WIRED_BROKER_IP", "10.77.0.20")
EMQX_IMAGE = cfg("EMQX_IMAGE", "emqx/emqx:5.8.0")
MOSQ_IMAGE = cfg("MOSQUITTO_IMAGE", "eclipse-mosquitto:2.0.22")
NANO_IMAGE = cfg("NANOMQ_IMAGE", "emqx/nanomq:0.24.11")
API_KEY = cfg("EMQX_API_KEY", "mqbench")
API_SECRET = cfg("EMQX_API_SECRET", "mqbench-" + base64.b32encode(BROKER_HOST.encode()).decode()[:12].lower())
DASH_USER = cfg("EMQX_DASHBOARD_USER", "admin")
DASH_PASS = cfg("EMQX_DASHBOARD_PASS", "public")
CLUSTER_SERVICE = cfg("CLUSTER_SERVICE", "emqx")
REPS_SCALE = float(cfg("REPS_SCALE", "1"))
KEEP_PCAP = cfg("KEEP_PCAP", "0") == "1"
RES = os.path.expanduser(cfg("RESULTS_DIR", "~/mqbench-results"))
REMOTE_DIR = "~/mqbench"
MQB = os.path.join(KIT, "bin", "mqbench-" + {"aarch64": "arm64", "arm64": "arm64", "x86_64": "amd64"}.get(platform.machine(), platform.machine()))

# ---------------------------------------------------------------- plan
# Every number that appears in the manuscript's Methodology is defined here.
PLAN = {
    "client_inflight": 20,          # paho-mqtt max_inflight_messages default (original study)
    "payload": 19,                  # bytes, as in the original study
    "drain_s": 15,                  # EMQX 5.8 retry_interval is infinity: no resend within a connection
    "late_s": 5,                    # the original study's drain; later deliveries are counted as late
    "default_limits": {"max_inflight": 32, "max_mqueue_len": 1000},
    "raised_limits": {"max_inflight": 128, "max_mqueue_len": 200000},
    "window_limits": {"max_inflight": 128, "max_mqueue_len": 1000},
    "raisedfs_limits": {"max_inflight": 128, "max_mqueue_len": 200000, "fs_mailbox": 200000, "fs_heap": "512MB"},
    "rate_window": {"reps": 3, "rates": [2000, 4000, 8000]},
    "burst_raisedfs": {"reps": 20},
    "brokers_board": {"reps": 3, "brokers": ["mosquitto", "nanomq"]},
    "wifi_bg_ext": {"reps": 3, "rates": [1000, 2000]},
    "endurance": {"rates": {0: 2000, 1: 2000, 2: 500}, "publishers": 100, "warmup_s": 10, "duration_s": 1200},
    "baseline": {"reps": 10, "rate": 100, "total": 100},
    "burst": {"reps": 20, "publishers": 1001, "per_publisher": 10, "interval_s": 0.1},   # 10 messages at 10 Hz, all in phase
    "paced_burst": {"reps": 10, "publishers": 1001, "spread_s": 10},
    "burst_raised": {"reps": 20},
    "rate": {"reps": 3, "publishers": 100, "rates": [500, 1000, 2000, 4000, 8000, 16000], "warmup_s": 5, "duration_s": 20},
    "pubs": {"reps": 3, "counts": [10, 100, 250, 500, 1001], "rate": 2000, "warmup_s": 5, "duration_s": 20},
    "payload_sweep": {"reps": 3, "sizes": [19, 256, 1024, 4096], "rate": 2000, "publishers": 100, "warmup_s": 5, "duration_s": 20},
    "fanout": {"reps": 3, "variants": [["sub1", 1, ""], ["sub2", 2, ""], ["sub4", 4, ""], ["shared4", 4, "g"]], "rate": 1000, "publishers": 100, "warmup_s": 5, "duration_s": 20},
    "decomp": {"reps": 3, "rates": [500, 2000, 8000], "publishers": 100, "warmup_s": 5, "duration_s": 15},
    "network": {"reps": 3, "conditions": ["wired", "wifi", "wifi_bg", "wifi_netem"], "rate": 1000, "publishers": 100, "warmup_s": 5, "duration_s": 20,
                "bg_mbps": 25, "netem": "delay 5ms 1ms distribution normal loss 0.5%"},
    "brokers": {"reps": 3, "brokers": ["emqx", "mosquitto", "nanomq"], "rates": [1000, 4000, 16000], "publishers": 100, "warmup_s": 5, "duration_s": 20},
    "coloc": {"reps": 5, "record_s": 600, "run_s": 600, "burst_at_s": 300, "burst_qos": 1, "warm_s": 60},
    # failover: steady load (1001 publishers x 1 msg/s for 30 s, node stopped 10 s in), first with the
    # publishers' node stopped, then with the subscriber's node; "between"/"mid" are the burst variants
    "failover": {"trials": 6, "publishers": 1001, "duration_s": 30, "stop_at_s": 10,
                 "modes": ["paced", "paced_sub", "between", "mid"], "burst_trials": 5,
                 "bursts": 3, "gap_s": 10, "per_publisher": 10, "interval_s": 0.1, "mid_offset_s": 0.5},
    # failover on two boards (plain Docker, host networking, static-seed cluster; the client host runs lb.py)
    "failover_board": {"trials": 6, "publishers": 1001, "duration_s": 30, "stop_at_s": 10, "modes": ["paced", "paced_sub"],
                       "lb_port": 11883, "fresh_each_trial": True,
                       "rate": 500},   # 1001 publishers at 0.5 msg/s: QoS 2 saturates the board at 1000 msg/s
    # the real PeraSwarm stack (swarm simulator + 10 virtual robots, from /pera-draft on the broker board)
    "pera_record": {"warm_s": 60, "record_s": 600},
    "pera_trace": {"warm_s": 60, "record_s": 300, "filter": "v1/#"},   # EMQX's default ACL denies a subscription to '#' 
    "coloc_pera": {"reps": 3, "paced_rate": 1000, "publishers": 100, "warmup_s": 5, "duration_s": 20, "warm_s": 60},
    "coloc_synth": {"reps": 3, "paced_rate": 1000, "publishers": 100, "warmup_s": 5, "duration_s": 20},
    "cpubench": {"seconds": 5},
    "loopback": {"reps": 3, "rates": [1000, 2000, 4000, 8000], "burst_reps": 5},
    "etsi_load": {"reps": 10, "rate": 2000, "publishers": 100, "warmup_s": 10, "duration_s": 600},
    "overhead": {"seconds": 120},
    # follow-up runs of 18 Dec 2026: CPU benchmark, the preliminary measurements' Python burst, failover diagnostics
    "coremark": {"runs_t1": 3, "runs_t4": 3, "runs_other": 1, "args": "0x0 0x0 0x66 0 7 1 2000"},
    "pyburst": {"reps": 5, "n": 1001, "budget_s": 1.0, "linger_s": 15, "quiet_s": 3, "drain_max_s": 15},
    "burst_pc": {"reps": 3},
    # failover diagnostics: the Zero 3 node is stopped in every trial (the case in which publishers did not
    # come back), the subscriber is on the Zero 2W; EMQX logs at level info, collected with each trial
    "failover_diag": {"publishers": 1001, "duration_s": 30, "stop_at_s": 10, "rate": 500, "lb_port": 11883,
                      "snapshot_after_s": 15,
                      "arms": [["stop_q2", 2, "stop", {}, 5, 0], ["stop_q1", 1, "stop", {}, 3, 0],
                               ["locklocal_q2", 2, "stop", {"EMQX_BROKER__SESSION_LOCKING_STRATEGY": "local"}, 3, 0],
                               ["kill_q2", 2, "kill", {}, 3, 0], ["stop2w_q2", 2, "stop", {}, 2, 1]]},
    # the failover diagnostics showed the surviving Zero 2W node running out of file
    # descriptors (EMFILE); the same Zero 3-stop trials with the containers' descriptor limit raised
    "failover_fix": {"publishers": 1001, "duration_s": 30, "stop_at_s": 10, "rate": 500, "lb_port": 11883,
                     "snapshot_after_s": 15, "docker_args": "--ulimit nofile=1048576:1048576", "log_level": "warning",
                     # arm: name, QoS, stop/kill, extra env, trials, index of the node stopped, subscriber on that node
                     "arms": [["fix_q2", 2, "stop", {}, 3, 0], ["fix_q1", 1, "stop", {}, 3, 0], ["fix_q0", 0, "stop", {}, 3, 0],
                              ["fixsub_q2", 2, "stop", {}, 2, 0, True], ["fixsub_q1", 1, "stop", {}, 2, 0, True],
                              ["fixsub_q0", 0, "stop", {}, 2, 0, True]]},
    # the Python burst with publisher and subscriber on separate hosts, as in the preliminary
    # measurements: publishers on the Zero 2W, subscriber on this PC
    "pyburst_split": {"reps": 5},
}
ORDER = ["limits", "pyburst_split", "failover_fix", "coremark", "pyburst", "failover_diag", "burst_pc", "cpubench", "loopback", "rate_window", "burst_raisedfs", "brokers_board", "wifi_bg_ext", "endurance", "pera_record", "pera_trace", "coloc_pera", "failover_board", "overhead", "baseline", "burst", "paced_burst", "burst_raised", "rate", "coloc_synth", "pubs",
         "payload_sweep", "fanout", "decomp", "network", "brokers", "coloc", "failover", "etsi_load"]

def reps(n):
    return max(1, int(round(n * REPS_SCALE)))

# ---------------------------------------------------------------- utils
def log(msg):
    line = f"[{datetime.datetime.now():%H:%M:%S}] {msg}"
    print(line, flush=True)
    os.makedirs(RES, exist_ok=True)
    with open(os.path.join(RES, "run.log"), "a") as f:
        f.write(line + "\n")

def sh(cmd, check=False, timeout=600, capture=True):
    r = subprocess.run(cmd, shell=True, capture_output=capture, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"{cmd}: {r.stderr.strip()}")
    return r

SSH_OPTS = "-o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15"
if cfg("SSH_KEY"):
    SSH_OPTS += f" -i {cfg('SSH_KEY')}"
if cfg("SSH_CONTROL"):   # reuse one connection per host, so that a timed command (docker stop) starts quickly
    SSH_OPTS += " -o ControlMaster=auto -o ControlPath=/tmp/mqb-ssh-%r@%h -o ControlPersist=900"
def ssh(host, cmd, check=False, timeout=600):
    return sh(f"ssh {SSH_OPTS} {host} {shlex.quote(cmd)}", check=check, timeout=timeout)

def scp_from(host, remote, local):
    return sh(f"scp -q {SSH_OPTS} {host}:{remote} {shlex.quote(local)}", timeout=1800)

def scp_to(host, local, remote):
    return sh(f"scp -q {SSH_OPTS} {shlex.quote(local)} {host}:{remote}", check=True)

def local_ip(iface):
    r = sh(f"ip -4 -o addr show dev {iface}")
    m = re.search(r"inet (\d+\.\d+\.\d+\.\d+)", r.stdout)
    return m.group(1) if m else ""

def tcp_counters_local():
    lines = [l.split() for l in open("/proc/net/snmp") if l.startswith("Tcp:")]
    return {k: int(v) for k, v in zip(lines[0][1:], lines[1][1:]) if k in ("RetransSegs", "OutSegs", "InSegs")}

def tcp_counters_remote(host):
    r = ssh(host, "grep ^Tcp: /proc/net/snmp")
    lines = [l.split() for l in r.stdout.splitlines()]
    if len(lines) < 2:
        return {}
    return {k: int(v) for k, v in zip(lines[0][1:], lines[1][1:]) if k in ("RetransSegs", "OutSegs", "InSegs")}

def clock_probe(host):
    """Offset of the remote clock (remote - local) and its +/- bound, in ms."""
    t0 = time.time()
    r = ssh(host, "date +%s.%N")
    t1 = time.time()
    try:
        tr = float(r.stdout.strip())
    except ValueError:
        return None
    return {"offset_ms": (tr - (t0 + t1) / 2) * 1e3, "bound_ms": (t1 - t0) / 2 * 1e3}

STATE_PATH = os.path.join(RES, "state.json")
def state():
    try:
        return json.load(open(STATE_PATH))
    except Exception:
        return {"done": []}

def mark_done(key):
    s = state()
    s["done"].append(key)
    json.dump(s, open(STATE_PATH, "w"))

def is_done(key):
    return key in state()["done"]

# ---------------------------------------------------------------- broker control
class Broker:
    def __init__(self, host_ssh=None, host=None):
        self.ssh_host = host_ssh or BROKER_SSH
        self.host = host or BROKER_HOST
        self.kind = None
        self.token = None

    def start(self, kind="emqx", limits="default"):
        lim = PLAN.get(f"{limits}_limits", PLAN["default_limits"])
        ssh(self.ssh_host, "docker rm -f mqb-broker >/dev/null 2>&1; true")
        if kind == "emqx":
            env = {"EMQX_MQTT__MAX_INFLIGHT": lim["max_inflight"], "EMQX_MQTT__MAX_MQUEUE_LEN": lim["max_mqueue_len"],
                   "EMQX_MQTT__MQUEUE_STORE_QOS0": "true", "EMQX_API_KEY__BOOTSTRAP_FILE": "/opt/emqx/etc/mqb_api_key.conf",
                   "EMQX_LOG__CONSOLE__LEVEL": "warning"}
            if "fs_mailbox" in lim:
                env["EMQX_FORCE_SHUTDOWN__MAX_MAILBOX_SIZE"] = lim["fs_mailbox"]
                env["EMQX_FORCE_SHUTDOWN__MAX_HEAP_SIZE"] = lim["fs_heap"]
            envs = " ".join(f"-e {k}={v}" for k, v in env.items())
            cmd = (f"docker run -d --name mqb-broker -p 1883:1883 -p 18083:18083 {envs} "
                   f"-v $HOME/mqbench/api_key.conf:/opt/emqx/etc/mqb_api_key.conf:ro {EMQX_IMAGE}")
        elif kind == "mosquitto":
            cmd = (f"docker run -d --name mqb-broker -p 1883:1883 "
                   f"-v $HOME/mqbench/mosquitto.conf:/mosquitto/config/mosquitto.conf:ro {MOSQ_IMAGE}")
        elif kind == "nanomq":
            cmd = f"docker run -d --name mqb-broker -p 1883:1883 {NANO_IMAGE}"
        else:
            raise ValueError(kind)
        r = ssh(self.ssh_host, cmd)
        if r.returncode != 0 and "allocated" in r.stderr:
            # a Docker Swarm service (the failover cluster) holds port 1883: scale it down
            log(f"port 1883 busy on broker host; scaling swarm service {CLUSTER_SERVICE} to 0")
            ssh(self.ssh_host, f"docker service scale {CLUSTER_SERVICE}=0 >/dev/null 2>&1; docker rm -f mqb-broker >/dev/null 2>&1; true", timeout=300)
            time.sleep(10)
            r = ssh(self.ssh_host, cmd)
        if r.returncode != 0:
            raise RuntimeError(f"broker start failed: {r.stderr.strip()[-300:]}")
        self.kind, self.limits, self.token = kind, limits, None
        self.wait_ready()
        if kind == "emqx":
            self.slow_subs(enable=True)

    def wait_ready(self, timeout=240):
        t0 = time.time()
        while time.time() - t0 < timeout:
            try:
                with socket.create_connection((self.host, 1883), timeout=2):
                    pass
                if self.kind != "emqx":
                    time.sleep(2)
                    return
                with urllib.request.urlopen(f"http://{self.host}:18083/status", timeout=3) as r:
                    if b"is running" in r.read():
                        time.sleep(3)
                        return
            except Exception:
                pass
            time.sleep(2)
        raise RuntimeError(f"{self.kind} did not become ready on {self.host}")

    def api(self, path, method="GET", body=None):
        url = f"http://{self.host}:18083/api/v5/{path}"
        data = json.dumps(body).encode() if body is not None else None
        for attempt in ("key", "login"):
            req = urllib.request.Request(url, data=data, method=method)
            req.add_header("Content-Type", "application/json")
            if attempt == "key":
                req.add_header("Authorization", "Basic " + base64.b64encode(f"{API_KEY}:{API_SECRET}".encode()).decode())
            else:
                if not self.token:
                    lr = urllib.request.Request(f"http://{self.host}:18083/api/v5/login",
                                                data=json.dumps({"username": DASH_USER, "password": DASH_PASS}).encode(),
                                                headers={"Content-Type": "application/json"})
                    with urllib.request.urlopen(lr, timeout=10) as r:
                        self.token = json.load(r)["token"]
                req.add_header("Authorization", "Bearer " + self.token)
            try:
                with urllib.request.urlopen(req, timeout=15) as r:
                    txt = r.read()
                    return json.loads(txt) if txt else {}
            except urllib.error.HTTPError as e:
                if e.code in (401, 403) and attempt == "key":
                    continue
                raise
        return None

    def metrics(self):
        if self.kind not in ("emqx", "cluster"):
            return {}
        try:
            m = self.api("metrics?aggregate=true")
            return m if isinstance(m, dict) else (m[0] if m else {})
        except Exception as e:
            return {"error": str(e)}

    def stats(self):
        try:
            return self.api("stats?aggregate=true")
        except Exception as e:
            return {"error": str(e)}

    def slow_subs(self, enable=None):
        try:
            if enable:
                self.api("slow_subscriptions/settings", "PUT", {"enable": True, "threshold": "100ms",
                         "expire_interval": "300s", "top_k_num": 1000, "stats_type": "whole"})
                return None
            return self.api("slow_subscriptions?page=1&limit=1000")
        except Exception as e:
            return {"error": str(e)}

    def slow_subs_clear(self):
        try:
            self.api("slow_subscriptions", "DELETE")
        except Exception:
            pass

    def stop(self):
        ssh(self.ssh_host, "docker rm -f mqb-broker >/dev/null 2>&1; true")

    def image_info(self):
        img = {"emqx": EMQX_IMAGE, "mosquitto": MOSQ_IMAGE, "nanomq": NANO_IMAGE}.get(self.kind, "")
        r = ssh(self.ssh_host, f"docker image inspect --format '{{{{.Id}}}} {{{{.Architecture}}}}' {img}")
        return {"image": img, "id": r.stdout.strip()}

class Sampler:
    def __init__(self, host_ssh, tag):
        self.h, self.tag = host_ssh, tag
        r = ssh(host_ssh, f"mkdir -p {REMOTE_DIR}/out; nohup python3 {REMOTE_DIR}/sampler.py {REMOTE_DIR}/out/{tag}.jsonl 1 "
                          f"node_exporter cadvisor prometheus beam.smp mosquitto nanomq dockerd containerd "
                          f">/dev/null 2>&1 & echo $!")
        self.pid = r.stdout.strip()

    def stop(self, local_dir):
        ssh(self.h, f"kill {self.pid} 2>/dev/null; true")
        os.makedirs(local_dir, exist_ok=True)
        scp_from(self.h, f"{REMOTE_DIR}/out/{self.tag}.jsonl", os.path.join(local_dir, f"sampler_{self.tag}.jsonl"))
        ssh(self.h, f"rm -f {REMOTE_DIR}/out/{self.tag}.jsonl")

# ---------------------------------------------------------------- one run
def run_mqbench(key, outdir, mq, broker, on_event=None, extra_meta=None, hooks=None):
    """Execute one mqbench run with counter snapshots. Returns summary or None."""
    if is_done(key):
        return None
    if os.path.isdir(outdir):
        shutil.rmtree(outdir)
    os.makedirs(outdir)
    mq.setdefault("client_inflight", PLAN["client_inflight"])
    mq.setdefault("payload", PLAN["payload"])
    mq.setdefault("late_s", PLAN["late_s"])
    mq["out_dir"] = outdir
    mq["run_id"] = re.sub(r"[^A-Za-z0-9]", "", key)[-40:] + format(random.getrandbits(24), "06x")
    path = os.path.join(outdir, "run.json")
    json.dump(mq, open(path, "w"), indent=1)
    meta = {"key": key, "started": time.time(), "broker_kind": broker.kind if broker else None,
            "broker_limits": getattr(broker, "limits", None), "clock": clock_probe(broker.ssh_host) if broker else None}
    if extra_meta:
        meta.update(extra_meta)
    meta["tcp_client_before"] = tcp_counters_local()
    if broker:
        meta["tcp_broker_before"] = tcp_counters_remote(broker.ssh_host)
        meta["metrics_before"] = broker.metrics()
        if broker.kind == "emqx":
            broker.slow_subs_clear()
    if hooks and "pre" in hooks:
        hooks["pre"](meta)
    proc = subprocess.Popen([MQB, "run", "-config", path], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    events = []
    for line in proc.stdout:
        if line.startswith("EVENT"):
            p = line.split()
            events.append(p[1:])
            if on_event:
                on_event(p[1:], meta)
    err = proc.stderr.read()
    proc.wait()
    meta["events"] = events
    if hooks and "post" in hooks:
        hooks["post"](meta)
    if broker:
        meta["metrics_after"] = broker.metrics()
        meta["tcp_broker_after"] = tcp_counters_remote(broker.ssh_host)
        if broker.kind == "emqx":
            meta["slow_subs"] = broker.slow_subs()
            meta["stats_after"] = broker.stats()
    meta["tcp_client_after"] = tcp_counters_local()
    meta["finished"] = time.time()
    meta["returncode"] = proc.returncode
    meta["stderr"] = err[-4000:]
    json.dump(meta, open(os.path.join(outdir, "meta.json"), "w"), indent=1)
    if proc.returncode != 0:
        log(f"  FAILED {key}: {err.strip()[-300:]}")
        return None
    try:
        summ = json.load(open(os.path.join(outdir, "summary.json")))
        w = summ["workloads"][0]
        lat = w["Latency"][0]
    except (OSError, ValueError, KeyError, IndexError) as e:
        log(f"  FAILED {key}: unreadable summary.json ({e!r})")
        return None
    f = lambda v, d=2: f"{v:.{d}f}" if isinstance(v, (int, float)) else "n/a"
    log(f"  {key}: sent {w['Sent']} recv {w['UniqueRecv']} lost {w['Lost']} "
        f"p50 {f(lat.get('p50'))} p99 {f(lat.get('p99'))} ms "
        f"gen-host CPU {f(summ.get('client_host_cpu_pct'), 0)}%")
    mark_done(key)
    return summ

def paced(n, rate, warm, dur, total=0, payload=None, start=0.0, name="paced"):
    w = {"name": name, "type": "paced", "publishers": n, "rate": rate, "warmup_s": warm, "duration_s": dur, "start_s": start}
    if total:
        w["total"] = total
    if payload:
        w["payload"] = payload
    return w

def base_cfg(broker_addr, qos, bind_ip="", **kw):
    d = {"broker": broker_addr, "bind_ip": bind_ip, "qos": qos, "clean_session": True, "connect_rate": 200,
         "subscribers": 1, "drain_s": PLAN["drain_s"], "early_exit": True, "raw_logs": False}
    d.update(kw)
    return d

def wifi_bind():
    return local_ip(CLIENT_WIFI)

def qos_order(seed):
    q = [0, 1, 2]
    random.Random(seed).shuffle(q)
    return q

def phase_dir(*parts):
    return os.path.join(RES, *[str(p) for p in parts])

# ---------------------------------------------------------------- phases
def ph_overhead():
    key = "overhead"
    if is_done(key):
        return
    b = Broker(); b.start("emqx")
    s = Sampler(BROKER_SSH, "overhead")
    time.sleep(PLAN["overhead"]["seconds"])
    s.stop(phase_dir("overhead"))
    b.stop()
    mark_done(key)

def sweep(phase, cells, nreps, broker_kind="emqx", limits="default", mk=None, addr=None, bind=None, pre_rep=None, post_rep=None):
    """cells: list of (cell_name, params). mk(params, qos) -> mqbench cfg."""
    b = Broker()
    for rep in range(1, nreps + 1):
        keys = [f"{phase}/{c}/q{q}/r{rep}" for c, _ in cells for q in (0, 1, 2)]
        if all(is_done(k) for k in keys):
            continue
        log(f"{phase}: rep {rep}/{nreps} (restarting {broker_kind})")
        b.start(broker_kind, limits)
        if pre_rep:
            pre_rep(rep)
        s = Sampler(BROKER_SSH, f"{phase.replace('/', '_')}_r{rep}")
        try:
            for cname, params in cells:
                for q in qos_order(zlib.crc32(f'{phase}/{cname}/{rep}'.encode())):
                    key = f"{phase}/{cname}/q{q}/r{rep}"
                    mq = mk(params, q)
                    mq["broker"] = addr or f"{BROKER_HOST}:1883"
                    mq["bind_ip"] = bind if bind is not None else wifi_bind()
                    run_mqbench(key, phase_dir(phase, cname, f"q{q}", f"r{rep}"), mq, b)
                    time.sleep(5)
        finally:
            s.stop(phase_dir(phase, "_sampler"))
            if post_rep:
                post_rep(rep)
    b.stop()

def ph_baseline():
    p = PLAN["baseline"]
    sweep("baseline", [("low", None)], reps(p["reps"]),
          mk=lambda _, q: base_cfg("", q, raw_logs=True, early_exit=False, drain_s=PLAN["drain_s"],
                                   workloads=[paced(1, p["rate"], 0, 0, total=p["total"])]))

def burst_wl(n, per, interval=None):
    if interval is None:
        interval = PLAN["burst"].get("interval_s", 0)
    w = {"name": "burst", "type": "burst", "publishers": n, "per_publisher": per}
    if interval:
        w["interval_s"] = interval
    return w

def ph_burst():
    p = PLAN["burst"]
    sweep("burst", [("default", None)], reps(p["reps"]),
          mk=lambda _, q: base_cfg("", q, raw_logs=True, early_exit=False, workloads=[burst_wl(p["publishers"], p["per_publisher"])]))

def ph_paced_burst():
    p, b = PLAN["paced_burst"], PLAN["burst"]
    total = b["publishers"] * b["per_publisher"]
    sweep("paced_burst", [("spread%ds" % p["spread_s"], None)], reps(p["reps"]),
          mk=lambda _, q: base_cfg("", q, raw_logs=True, early_exit=False,
                                   workloads=[paced(p["publishers"], total / p["spread_s"], 0, p["spread_s"], total=total)]))

def ph_burst_raised():
    p = PLAN["burst"]
    sweep("burst_raised", [("raised", None)], reps(PLAN["burst_raised"]["reps"]), limits="raised",
          mk=lambda _, q: base_cfg("", q, raw_logs=True, early_exit=False, workloads=[burst_wl(p["publishers"], p["per_publisher"])]))

def ph_rate():
    p = PLAN["rate"]
    cells = [(f"R{r}", r) for r in p["rates"]]
    sweep("rate", cells, reps(p["reps"]),
          mk=lambda r, q: base_cfg("", q, raw_logs=r * (p["warmup_s"] + p["duration_s"]) <= 200000,
                                   workloads=[paced(p["publishers"], r, p["warmup_s"], p["duration_s"])]))

def ph_pubs():
    p = PLAN["pubs"]
    cells = [(f"N{n}", n) for n in p["counts"]]
    sweep("pubs", cells, reps(p["reps"]),
          mk=lambda n, q: base_cfg("", q, workloads=[paced(n, p["rate"], p["warmup_s"], p["duration_s"])]))

def ph_payload_sweep():
    p = PLAN["payload_sweep"]
    cells = [(f"B{s}", s) for s in p["sizes"]]
    sweep("payload_sweep", cells, reps(p["reps"]),
          mk=lambda s, q: base_cfg("", q, payload=s, workloads=[paced(p["publishers"], p["rate"], p["warmup_s"], p["duration_s"], payload=s)]))

def ph_fanout():
    p = PLAN["fanout"]
    cells = [(v[0], v) for v in p["variants"]]
    sweep("fanout", cells, reps(p["reps"]),
          mk=lambda v, q: base_cfg("", q, subscribers=v[1], shared_group=v[2],
                                   workloads=[paced(p["publishers"], p["rate"], p["warmup_s"], p["duration_s"])]))

# ---- decomposition (packet captures on both hosts)
def ph_decomp():
    p = PLAN["decomp"]
    cells = [(f"R{r}", ("paced", r)) for r in p["rates"]] + [("burst", ("burst", 0))]
    b = Broker()
    for rep in range(1, reps(p["reps"]) + 1):
        keys = [f"decomp/{c}/q{q}/r{rep}" for c, _ in cells for q in (0, 1, 2)]
        if all(is_done(k) for k in keys):
            continue
        log(f"decomp: rep {rep}")
        b.start("emqx")
        for cname, (kind, r) in cells:
            for q in qos_order(zlib.crc32(f'decomp/{cname}/{rep}'.encode())):
                key = f"decomp/{cname}/q{q}/r{rep}"
                if is_done(key):
                    continue
                outdir = phase_dir("decomp", cname, f"q{q}", f"r{rep}")
                wl = burst_wl(PLAN["burst"]["publishers"], PLAN["burst"]["per_publisher"]) if kind == "burst" \
                    else paced(p["publishers"], r, p["warmup_s"], p["duration_s"])
                mq = base_cfg(f"{BROKER_HOST}:1883", q, bind_ip=wifi_bind(), raw_logs=True, drain_s=PLAN["drain_s"], workloads=[wl])
                tag = f"mqbcap_{rep}_{cname}_{q}"
                user = os.environ.get("USER", "root")
                ruser = BROKER_SSH.split("@")[0] if "@" in BROKER_SSH else user
                cap = {}

                def pre(meta, tag=tag, cap=cap):
                    cap["local"] = subprocess.Popen(
                        f"sudo -n tcpdump -i {CLIENT_WIFI} -s 0 -B 32768 --time-stamp-precision=nano -Z {user} -w /tmp/{tag}_client.pcap 'tcp port 1883'",
                        shell=True, stderr=subprocess.DEVNULL)
                    ssh(BROKER_SSH, f"nohup sudo -n tcpdump -i {BROKER_WIFI} -s 0 -B 16384 --time-stamp-precision=nano -Z {ruser} "
                                    f"-w /tmp/{tag}_broker.pcap 'tcp port 1883' >/dev/null 2>&1 &")
                    time.sleep(2)

                def post(meta, tag=tag, cap=cap):
                    time.sleep(1)
                    sh(f"pkill -INT -f {tag}_client")
                    ssh(BROKER_SSH, f"pkill -INT -f {tag}_broker; sleep 2; true")
                    try:
                        cap["local"].wait(timeout=20)
                    except Exception:
                        pass

                summ = run_mqbench(key, outdir, mq, b, hooks={"pre": pre, "post": post})
                if summ is not None:
                    scp_from(BROKER_SSH, f"/tmp/{tag}_broker.pcap", os.path.join(outdir, "broker.pcap"))
                    shutil.move(f"/tmp/{tag}_client.pcap", os.path.join(outdir, "client.pcap"))
                    ssh(BROKER_SSH, f"rm -f /tmp/{tag}_broker.pcap")
                    r = sh(f"{sys.executable} {os.path.join(KIT, 'decompose.py')} {shlex.quote(outdir)} {BROKER_HOST}", timeout=3600)
                    log("    decompose: " + (r.stdout.strip().splitlines() or ["?"])[-1])
                    if not KEEP_PCAP and r.returncode == 0:
                        for f in ("broker.pcap", "client.pcap"):
                            os.remove(os.path.join(outdir, f))
                time.sleep(5)
    b.stop()

# ---- network sensitivity
def net_setup(cond):
    p = PLAN["network"]
    if cond == "wired":
        sh(f"sudo -n ip link set {CLIENT_ETH} up; sudo -n ip addr add {WIRED_CLIENT_IP}/24 dev {CLIENT_ETH} 2>/dev/null; true")
        ssh(BROKER_SSH, f"sudo -n ip link set {BROKER_ETH} up; sudo -n ip addr add {WIRED_BROKER_IP}/24 dev {BROKER_ETH} 2>/dev/null; true")
        time.sleep(3)
        if sh(f"ping -c 3 -W 2 -I {CLIENT_ETH} {WIRED_BROKER_IP}").returncode != 0:
            raise RuntimeError("wired path not reachable: connect an Ethernet cable between the client and broker boards")
        return f"{WIRED_BROKER_IP}:1883", WIRED_CLIENT_IP
    if cond == "wifi_bg":
        if not BG_SSH:
            raise RuntimeError("BG_SSH not set")
        sh("pkill -f 'iperf3 -s -p 5299' ; true")
        subprocess.Popen("iperf3 -s -p 5299", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(1)
        ssh(BG_SSH, f"pkill -f 'iperf3 -c' ; nohup iperf3 -c {wifi_bind()} -p 5299 -u -b {p['bg_mbps']}M -l 1200 -t 86400 "
                    f">/tmp/mqb_iperf.log 2>&1 &")
        time.sleep(3)
    if cond == "wifi_netem":
        sh(f"sudo -n tc qdisc replace dev {CLIENT_WIFI} root netem {p['netem']}", check=True)
        ssh(BROKER_SSH, f"sudo -n tc qdisc replace dev {BROKER_WIFI} root netem {p['netem']}", check=True)
    return f"{BROKER_HOST}:1883", wifi_bind()

def net_teardown(cond):
    if cond == "wifi_bg":
        if BG_SSH:
            ssh(BG_SSH, "pkill -f 'iperf3 -c'; cp /tmp/mqb_iperf.log /tmp/mqb_iperf_last.log 2>/dev/null; true")
        sh("pkill -f 'iperf3 -s -p 5299'; true")
    if cond == "wifi_netem":
        sh(f"sudo -n tc qdisc del dev {CLIENT_WIFI} root 2>/dev/null; true")
        ssh(BROKER_SSH, f"sudo -n tc qdisc del dev {BROKER_WIFI} root 2>/dev/null; true")

def ph_network():
    p = PLAN["network"]
    for cond in p["conditions"]:
        phase = f"network/{cond}"
        keys = [f"{phase}/R{p['rate']}/q{q}/r{r}" for q in (0, 1, 2) for r in range(1, reps(p["reps"]) + 1)]
        if all(is_done(k) for k in keys):
            continue
        try:
            addr, bind = net_setup(cond)
        except Exception as e:
            log(f"network/{cond}: SKIPPED ({e})")
            net_teardown(cond)
            continue
        try:
            sweep(phase, [(f"R{p['rate']}", p["rate"])], reps(p["reps"]), addr=addr, bind=bind,
                  mk=lambda r, q: base_cfg("", q, raw_logs=True, workloads=[paced(p["publishers"], r, p["warmup_s"], p["duration_s"])]))
        finally:
            net_teardown(cond)

# ---- broker comparison
def ph_brokers():
    p = PLAN["brokers"]
    bp = PLAN["burst"]
    for kind in p["brokers"]:
        cells = [(f"R{r}", ("paced", r)) for r in p["rates"]] + [("burst", ("burst", 0))]
        def mk(par, q):
            kind_, r = par
            if kind_ == "burst":
                return base_cfg("", q, raw_logs=True, early_exit=False, workloads=[burst_wl(bp["publishers"], bp["per_publisher"])])
            return base_cfg("", q, workloads=[paced(p["publishers"], r, p["warmup_s"], p["duration_s"])])
        sweep(f"brokers/{kind}", cells, reps(p["reps"]), broker_kind=kind, mk=mk)

# ---- co-location (PeraSwarm)
def ph_coloc():
    p = PLAN["coloc"]
    up_off, up_on = cfg("PERASWARM_UP_OFFHOST"), cfg("PERASWARM_UP_BROKERHOST")
    down_off, down_on = cfg("PERASWARM_DOWN_OFFHOST"), cfg("PERASWARM_DOWN_BROKERHOST")
    if not (up_off and up_on and down_off and down_on and BG_SSH):
        log("coloc: SKIPPED (set PERASWARM_UP_/DOWN_ commands and BG_SSH in config.env)")
        return
    b = Broker()
    trace = phase_dir("coloc", "peraswarm_trace.csv")
    if not os.path.exists(trace):
        log("coloc: recording a PeraSwarm trace (PeraSwarm on the second Khadas)")
        b.start("emqx")
        ssh(BG_SSH, up_off, check=True, timeout=900)
        time.sleep(p["warm_s"])
        os.makedirs(os.path.dirname(trace), exist_ok=True)
        sh(f"{MQB} record -broker {BROKER_HOST}:1883 -filter 'v1/#' -seconds {p['record_s']} -out {trace}.tmp", timeout=p["record_s"] + 120, check=True)
        ssh(BG_SSH, down_off, timeout=900)
        os.rename(trace + ".tmp", trace)
    for cond, host, up, down in (("offhost", BG_SSH, up_off, down_off), ("onhost", BROKER_SSH, up_on, down_on)):
        for rep in range(1, reps(p["reps"]) + 1):
            key = f"coloc/{cond}/r{rep}"
            if is_done(key):
                continue
            log(f"coloc: {cond} rep {rep}")
            b.start("emqx")
            ssh(host, up, check=True, timeout=900)
            s = Sampler(BROKER_SSH, f"coloc_{cond}_r{rep}")
            time.sleep(p["warm_s"])
            try:
                mq = base_cfg(f"{BROKER_HOST}:1883", 2, bind_ip=wifi_bind(), raw_logs=True, early_exit=False,
                              workloads=[{"name": "replay", "type": "replay", "trace": trace, "qos": -2},
                                         dict(burst_wl(PLAN["burst"]["publishers"], PLAN["burst"]["per_publisher"]),
                                              start_s=p["burst_at_s"], qos=p["burst_qos"])])
                run_mqbench(key, phase_dir("coloc", cond, f"r{rep}"), mq, b, extra_meta={"peraswarm_on": cond})
            finally:
                s.stop(phase_dir("coloc", cond, f"r{rep}"))
                ssh(host, down, timeout=900)
    b.stop()


# ---- co-location with synthetic computation (as in the emulated campaign, no monitoring stack)
HOG = """import time, sys
duty = float(sys.argv[1]); period = 0.02
while True:
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < duty * period: pass
    time.sleep(max(0, (1 - duty) * period))
"""

def ph_coloc_synth():
    """Emulated node: none / half (one hog at 50 % duty on the broker's core) / full (two hogs at 100 %).
    Board: the same per core: half = one 50 %-duty hog per core, full = two 100 % hogs per core."""
    p = PLAN["coloc_synth"]
    ncores = int((ssh(BROKER_SSH, "nproc").stdout.strip() or "4"))
    hog = os.path.join(KIT, "remote", "hog.py")
    open(hog, "w").write(HOG)
    ssh(BROKER_SSH, f"mkdir -p {REMOTE_DIR}")
    scp_to(BROKER_SSH, hog, f"{REMOTE_DIR}/hog.py")
    loads = {"none": [], "half": [0.5] * ncores, "full": [1.0] * (2 * ncores)}
    kill = "pkill -f 'mqbench/[h]og.py'; true"
    for load, duties in loads.items():
        def pre(rep, duties=duties, load=load):
            ssh(BROKER_SSH, kill)
            if duties:
                ssh(BROKER_SSH, " ".join(f"nohup python3 {REMOTE_DIR}/hog.py {d} >/dev/null 2>&1 &" for d in duties))
                time.sleep(3)
            log(f"coloc_synth/{load}: {len(duties)} hog process(es) on {ncores} cores")
        def post(rep):
            ssh(BROKER_SSH, kill)
        def mk(r, q):
            if r == 0:
                return base_cfg("", q, raw_logs=True, early_exit=False,
                                workloads=[burst_wl(PLAN["burst"]["publishers"], PLAN["burst"]["per_publisher"])])
            return base_cfg("", q, raw_logs=True, workloads=[paced(p["publishers"], r, p["warmup_s"], p["duration_s"])])
        try:
            sweep(f"coloc_synth/{load}", [("paced", p["paced_rate"]), ("burst", 0)], reps(p["reps"]),
                  mk=mk, pre_rep=pre, post_rep=post)
        finally:
            ssh(BROKER_SSH, kill)


# ---- loopback: mqbench on the broker board itself (127.0.0.1), i.e. the same cells without Wi-Fi
def ph_loopback():
    p = PLAN["loopback"]
    rdir = f"{REMOTE_DIR}/lb"
    ssh(BROKER_SSH, f"mkdir -p {rdir}")
    scp_to(BROKER_SSH, MQB, f"{REMOTE_DIR}/mqbench-bin")
    ssh(BROKER_SSH, f"chmod +x {REMOTE_DIR}/mqbench-bin")
    b = Broker()

    def container_addr():
        ip = ssh(BROKER_SSH, "docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' mqb-broker").stdout.strip()
        log(f"loopback: broker container at {ip or '127.0.0.1'}")
        return f"{ip or '127.0.0.1'}:1883"

    def one(key, outdir, mq):
        if is_done(key):
            return
        if os.path.isdir(outdir):
            shutil.rmtree(outdir)
        os.makedirs(outdir)
        mq.setdefault("client_inflight", PLAN["client_inflight"])
        mq.setdefault("payload", PLAN["payload"])
        mq.setdefault("late_s", PLAN["late_s"])
        mq["out_dir"] = f"/home/{BROKER_SSH.split('@')[0]}/mqbench/lb/out"
        mq["run_id"] = re.sub(r"[^A-Za-z0-9]", "", key)[-40:] + format(random.getrandbits(24), "06x")
        path = os.path.join(outdir, "run.json")
        json.dump(mq, open(path, "w"), indent=1)
        scp_to(BROKER_SSH, path, f"{rdir}/run.json")
        meta = {"key": key, "started": time.time(), "broker_kind": "emqx", "broker_limits": "default",
                "client": "broker host (loopback)", "metrics_before": b.metrics()}
        r = ssh(BROKER_SSH, f"rm -rf {rdir}/out; mkdir -p {rdir}/out; {REMOTE_DIR}/mqbench-bin run -config {rdir}/run.json "
                            f"> {rdir}/out/stdout.txt 2> {rdir}/out/stderr.txt; echo rc=$?", timeout=900)
        meta["metrics_after"] = b.metrics()
        meta["finished"] = time.time()
        meta["returncode"] = r.stdout.strip()
        for f in ("summary.json", "events.csv", "stdout.txt", "stderr.txt"):
            scp_from(BROKER_SSH, f"{rdir}/out/{f}", os.path.join(outdir, f))
        if not os.path.exists(os.path.join(outdir, "events.csv")):
            open(os.path.join(outdir, "events.csv"), "w").write("ns,client,event\n")
        json.dump(meta, open(os.path.join(outdir, "meta.json"), "w"), indent=1)
        try:
            summ = json.load(open(os.path.join(outdir, "summary.json")))
            w = summ["workloads"][0]; lat = w["Latency"][0]
        except (OSError, ValueError, KeyError, IndexError) as e:
            log(f"  FAILED {key}: {e!r}")
            return
        f = lambda v, d=2: f"{v:.{d}f}" if isinstance(v, (int, float)) else "n/a"
        log(f"  {key}: sent {w['Sent']} recv {w['UniqueRecv']} lost {w['Lost']} p50 {f(lat.get('p50'))} p99 {f(lat.get('p99'))} ms "
            f"host CPU {f(summ.get('client_host_cpu_pct'), 0)}%")
        mark_done(key)

    for rep in range(1, reps(p["reps"]) + 1):
        keys = [f"loopback/R{r}/q{q}/r{rep}" for r in p["rates"] for q in (0, 1, 2)]
        if all(is_done(k) for k in keys):
            continue
        log(f"loopback: rep {rep} (restarting emqx)")
        b.start("emqx")
        addr = container_addr()
        s = Sampler(BROKER_SSH, f"loopback_r{rep}")
        try:
            for r in p["rates"]:
                for q in qos_order(rep * 100 + r):
                    one(f"loopback/R{r}/q{q}/r{rep}", phase_dir("loopback", f"R{r}", f"q{q}", f"r{rep}"),
                        base_cfg(addr, q, workloads=[paced(PLAN["rate"]["publishers"], r, 5, 20)]))
        finally:
            s.stop(phase_dir("loopback", "_sampler"))
    for rep in range(1, p["burst_reps"] + 1):
        keys = [f"loopback/burst/q{q}/r{rep}" for q in (0, 1, 2)]
        if all(is_done(k) for k in keys):
            continue
        log(f"loopback burst: rep {rep} (restarting emqx)")
        b.start("emqx")
        addr = container_addr()
        s = Sampler(BROKER_SSH, f"loopback_burst_r{rep}")
        try:
            for q in qos_order(rep):
                one(f"loopback/burst/q{q}/r{rep}", phase_dir("loopback", "burst", f"q{q}", f"r{rep}"),
                    base_cfg(addr, q, early_exit=False,
                             workloads=[burst_wl(PLAN["burst"]["publishers"], PLAN["burst"]["per_publisher"])]))
        finally:
            s.stop(phase_dir("loopback", "_sampler"))
    b.stop()


# ---- added 9 Dec: in-flight window test, raised connection-shutdown limit, other brokers on the board
def _record_settings(phase):
    def pre(rep):
        r = ssh(BROKER_SSH, "docker exec mqb-broker emqx ctl conf show force_shutdown; "
                            "docker exec mqb-broker emqx ctl conf show mqtt | grep -E 'max_inflight|max_mqueue_len|mqueue_store_qos0'")
        d = phase_dir(phase); os.makedirs(d, exist_ok=True)
        open(os.path.join(d, f"settings_r{rep}.txt"), "w").write(r.stdout + r.stderr)
    return pre

def ph_rate_window():
    """Rate cells with only the in-flight window raised (128; queue left at 1000): tests the window bound."""
    p, pr = PLAN["rate_window"], PLAN["rate"]
    cells = [(f"R{r}", r) for r in p["rates"]]
    sweep("rate_window", cells, reps(p["reps"]), limits="window", pre_rep=_record_settings("rate_window"),
          mk=lambda r, q: base_cfg("", q, raw_logs=r * (pr["warmup_s"] + pr["duration_s"]) <= 200000,
                                   workloads=[paced(pr["publishers"], r, pr["warmup_s"], pr["duration_s"])]))

def ph_burst_raisedfs():
    """Burst with raised session limits and the connection-shutdown (mailbox) limit raised too."""
    p = PLAN["burst"]
    sweep("burst_raisedfs", [("raisedfs", None)], reps(PLAN["burst_raisedfs"]["reps"]), limits="raisedfs",
          pre_rep=_record_settings("burst_raisedfs"),
          mk=lambda _, q: base_cfg("", q, raw_logs=True, early_exit=False, workloads=[burst_wl(p["publishers"], p["per_publisher"])]))

def ph_brokers_board():
    """Mosquitto and NanoMQ on the board, same cells as the emulated broker comparison."""
    p, bp = PLAN["brokers"], PLAN["burst"]
    for kind in PLAN["brokers_board"]["brokers"]:
        cells = [(f"R{r}", ("paced", r)) for r in p["rates"]] + [("burst", ("burst", 0))]
        def mk(par, q):
            kind_, r = par
            if kind_ == "burst":
                return base_cfg("", q, raw_logs=True, early_exit=False, workloads=[burst_wl(bp["publishers"], bp["per_publisher"])])
            return base_cfg("", q, workloads=[paced(p["publishers"], r, p["warmup_s"], p["duration_s"])])
        sweep(f"brokers/{kind}", cells, reps(PLAN["brokers_board"]["reps"]), broker_kind=kind, mk=mk)


def ph_wifi_bg_ext():
    """Rate cells and the burst while an external station (started outside the kit) loads the Wi-Fi.
    The background level is named by the BG_LABEL environment variable, e.g. bg5 or bg10."""
    label = os.environ.get("BG_LABEL", "").strip()
    if not label:
        log("wifi_bg_ext: SKIPPED (set BG_LABEL; the background traffic is started by step 8)")
        return
    p, pr, bp = PLAN["wifi_bg_ext"], PLAN["rate"], PLAN["burst"]
    cells = [(f"R{r}", ("paced", r)) for r in p["rates"]] + [("burst", ("burst", 0))]
    def mk(par, q):
        kind_, r = par
        if kind_ == "burst":
            return base_cfg("", q, raw_logs=True, early_exit=False, workloads=[burst_wl(bp["publishers"], bp["per_publisher"])])
        return base_cfg("", q, raw_logs=True, workloads=[paced(pr["publishers"], r, pr["warmup_s"], pr["duration_s"])])
    sweep(f"wifi_bg/{label}", cells, reps(p["reps"]), mk=mk)

def ph_endurance():
    """One 20-minute run per QoS level at the highest rate that the 60-s rate tests sustained on the board
    (2000, 2000 and 500 msg/s), to see whether that capacity holds for 20 minutes (heat, memory, drift)."""
    p = PLAN["endurance"]
    sweep("endurance", [("cap", None)], 1,
          mk=lambda _, q: base_cfg("", q, raw_logs=True, early_exit=False,
                                   workloads=[paced(p["publishers"], p["rates"][q], p["warmup_s"], p["duration_s"])]))

# ---- CPU benchmark on both hosts (to compare a board core with the emulated node's core)
BENCH = r"""
set +e
echo "host $(hostname) model $(tr -d '\0' </proc/device-tree/model 2>/dev/null) cores $(nproc)"
lscpu | grep -E 'Model name|CPU max MHz'
echo "temp_before_mC $(cat /sys/class/thermal/thermal_zone0/temp 2>/dev/null)"
echo "== openssl sha256, 1 process"
openssl speed -seconds SECS -evp sha256 2>/dev/null | tail -1
echo "== openssl sha256, $(nproc) processes"
openssl speed -seconds SECS -multi $(nproc) -evp sha256 2>/dev/null | tail -1
echo "== python loop (1 process, 2e7 additions)"
python3 -c "import time
t=time.perf_counter(); s=0
for i in range(20000000): s+=i
print('pyloop_s', round(time.perf_counter()-t,3))"
echo "temp_after_mC $(cat /sys/class/thermal/thermal_zone0/temp 2>/dev/null)"
"""

def ph_cpubench():
    key = "cpubench"
    if is_done(key):
        return
    d = phase_dir("cpubench")
    os.makedirs(d, exist_ok=True)
    script = BENCH.replace("SECS", str(PLAN["cpubench"]["seconds"]))
    r = ssh(BROKER_SSH, script, timeout=900)
    open(os.path.join(d, "broker.txt"), "w").write(r.stdout + r.stderr)
    r = sh(script, timeout=900)
    open(os.path.join(d, "client.txt"), "w").write(r.stdout + r.stderr)
    r = sh(f"ping -c 100 -i 0.2 {BROKER_HOST}", timeout=120)
    open(os.path.join(d, "ping.txt"), "w").write(r.stdout + r.stderr)
    if shutil.which("iperf3"):
        ssh(BROKER_SSH, "pkill iperf3; nohup iperf3 -s >/dev/null 2>&1 &")
        time.sleep(2)
        out = ""
        for args in ("", "-R"):
            out += sh(f"iperf3 -c {BROKER_HOST} -t 10 {args}", timeout=60).stdout
        ssh(BROKER_SSH, "pkill iperf3; true")
        open(os.path.join(d, "iperf3.txt"), "w").write(out)
    mark_done(key)
    log("cpubench: done")

# ---- failover (two-node EMQX cluster in Docker Swarm)
def ph_failover():
    p = PLAN["failover"]
    if not NODE2_SSH:
        log("failover: SKIPPED (NODE2_SSH not set)")
        return
    Broker().stop()  # free port 1883 for the swarm ingress
    r = ssh(BROKER_SSH, f"docker service ls --format '{{{{.Name}}}}' | grep -x {CLUSTER_SERVICE}")
    if r.returncode != 0:
        stack = os.path.join(KIT, "cluster", "emqx-stack.yml")
        log(f"failover: service '{CLUSTER_SERVICE}' not found; deploying {stack}")
        scp_to(BROKER_SSH, stack, f"{REMOTE_DIR}/emqx-stack.yml")
        scp_to(BROKER_SSH, os.path.join(KIT, "remote", "api_key.conf"), f"{REMOTE_DIR}/api_key.conf")
        ssh(BROKER_SSH, f"docker stack deploy -c {REMOTE_DIR}/emqx-stack.yml mqb", check=True)
        globals()["CLUSTER_SERVICE"] = "mqb_emqx"
    ssh(BROKER_SSH, f"docker service scale {CLUSTER_SERVICE}=2 >/dev/null", timeout=600)
    cl = Broker(BROKER_SSH, BROKER_HOST)
    cl.kind = "cluster"
    info = {"service": ssh(BROKER_SSH, f"docker service inspect {CLUSTER_SERVICE}").stdout}
    os.makedirs(phase_dir("failover"), exist_ok=True)
    json.dump(info, open(phase_dir("failover", "service_inspect.json"), "w"))

    def healthy(timeout=300):
        t0 = time.time()
        while time.time() - t0 < timeout:
            try:
                nodes = cl.api("nodes")
                if len([n for n in nodes if n.get("node_status") == "running"]) >= 2:
                    return True
            except Exception:
                pass
            time.sleep(3)
        return False

    nodes_ssh = [BROKER_SSH, NODE2_SSH]

    def host_of_node(node):
        """SSH host whose EMQX container is the given node (emqx@<overlay ip>)."""
        ip = (node or "").split("@")[-1]
        for h in nodes_ssh:
            cid = ssh(h, f"docker ps -q -f name={CLUSTER_SERVICE}").stdout.strip().split("\n")[0]
            if cid and ip in ssh(h, f"docker exec {cid} hostname -i").stdout.split():
                return h
        return None

    for mode in p["modes"]:
        n_trials = p["trials"] if mode.startswith("paced") else p["burst_trials"]
        for q in (0, 1, 2):
            for t in range(1, reps(n_trials) + 1):
                key = f"failover/{mode}/q{q}/t{t}"
                if is_done(key):
                    continue
                if not healthy():
                    log("failover: cluster not healthy after 300 s; skipping trial")
                    continue
                target = nodes_ssh[t % 2]
                stop = {}

                def on_event(ev, meta, mode=mode, target=target, stop=stop):
                    if stop:
                        return
                    if mode.startswith("paced"):
                        if ev[0] != "release":
                            return
                        at = int(ev[1]) / 1e9 + p["stop_at_s"]
                    else:
                        if ev[0] != "burst":
                            return
                        b_idx, t_ns = int(ev[2]), int(ev[3])
                        if mode == "between" and b_idx == 0:
                            at = t_ns / 1e9 + p["gap_s"] / 2
                        elif mode == "mid" and b_idx == 1:
                            at = t_ns / 1e9 + p["mid_offset_s"]
                        else:
                            return
                    stop["planned"] = at

                    def do_stop():
                        time.sleep(max(0, at - time.time()))
                        try:
                            sub = cl.api(f"clients/sub-{meta.get('run_id', '')}-0")
                            stop["sub_node"] = sub.get("node") if isinstance(sub, dict) else None
                        except Exception:
                            stop["sub_node"] = None
                        tgt = target
                        if mode == "paced_sub":
                            tgt = host_of_node(stop["sub_node"]) or target
                        cid = ssh(tgt, f"docker ps -q -f name={CLUSTER_SERVICE}").stdout.strip().split("\n")[0]
                        stop["target"], stop["container"] = tgt, cid
                        stop["issued_ns"] = time.time_ns()
                        ssh(tgt, f"docker stop -t 10 {cid}")      # SIGTERM, then SIGKILL after 10 s
                        stop["returned_ns"] = time.time_ns()
                    threading.Thread(target=do_stop, daemon=True).start()

                if mode.startswith("paced"):
                    wl = paced(p["publishers"], p["publishers"], 0, p["duration_s"])   # 1 msg/s per publisher
                else:
                    wl = {"name": "bursts", "type": "burst", "publishers": p["publishers"], "per_publisher": p["per_publisher"],
                          "interval_s": p["interval_s"], "bursts": p["bursts"], "gap_s": p["gap_s"]}
                mq = base_cfg(f"{BROKER_HOST}:1883", q, bind_ip=wifi_bind(), raw_logs=True, early_exit=False,
                              clean_session=False, reconnect=True, drain_s=PLAN["drain_s"], workloads=[wl])

                def pre(meta, mq=mq):
                    meta["run_id"] = mq["run_id"]

                run_mqbench(key, phase_dir("failover", mode, f"q{q}", f"t{t}"), mq, cl, on_event=on_event,
                            hooks={"pre": pre, "post": lambda meta, stop=stop: meta.update({"stop": stop})})
                time.sleep(10)

# ---- the real PeraSwarm stack on the broker board (plain Docker; the old Swarm stack is left alone)
PERA_DIR = cfg("PERA_DIR", "/pera-draft")
PERA_CONTAINERS = {
    "pera-sim": f"-v {PERA_DIR}/swarm-simulator/.env:/app/.env swarm-simulator:latest",
    "pera-robots": (f"-v {PERA_DIR}/robot-library-java/src/resources/config/mqtt.properties:/app/src/resources/config/mqtt.properties "
                    f"-v {PERA_DIR}/robot-library-java/src/main/java/swarm/App.java:/app/src/main/java/swarm/App.java robot-library:latest"),
}

def pera_clients(b):
    """Clients connected to the broker other than mqbench's own."""
    try:
        d = b.api("clients?limit=1000&page=1")
        return sorted(c.get("clientid", "") for c in d.get("data", [])
                      if not re.match(r"^(pub|sub)-|^mqbench-", c.get("clientid", "")))
    except Exception:
        return []

def pera_up(b, warm_s, where):
    """Start (or restart) the simulator and the robots on the broker board; they reach the
    broker as 'emqx', as in the original stack. Returns the PeraSwarm clients seen."""
    for name, args in PERA_CONTAINERS.items():
        if ssh(BROKER_SSH, f"docker container inspect {name} >/dev/null 2>&1").returncode == 0:
            r = ssh(BROKER_SSH, f"docker start {name}")
        else:
            r = ssh(BROKER_SSH, f"docker run -d --name {name} --network host --add-host emqx:127.0.0.1 {args}")
            if r.returncode != 0:      # fall back to a bridge network that reaches the broker's published port
                ssh(BROKER_SSH, f"docker rm -f {name} >/dev/null 2>&1; true")
                r = ssh(BROKER_SSH, f"docker run -d --name {name} --add-host emqx:host-gateway {args}")
        if r.returncode != 0:
            raise RuntimeError(f"{name} did not start: {r.stderr.strip()[-300:]}")
        time.sleep(15 if name == "pera-sim" else 0)
    t0, last, stable = time.time(), [], 0
    while time.time() - t0 < 360:          # the robots start through Maven on the board: allow time
        time.sleep(10)
        cur = pera_clients(b)
        stable = stable + 1 if (cur and cur == last) else 0
        last = cur
        if stable >= 3:
            break
    log(f"{where}: PeraSwarm clients connected after {time.time() - t0:.0f} s: {len(last)} {last[:14]}")
    time.sleep(warm_s)
    return last

def pera_down():
    ssh(BROKER_SSH, "docker stop -t 5 " + " ".join(PERA_CONTAINERS) + " >/dev/null 2>&1; true", timeout=120)

def pera_logs(dest):
    for name in PERA_CONTAINERS:
        r = ssh(BROKER_SSH, f"docker logs --tail 300 {name} 2>&1")
        open(os.path.join(dest, f"{name}.log"), "w").write(r.stdout)

def ph_pera_record():
    """Record what the real PeraSwarm stack publishes, and what it costs the board."""
    p = PLAN["pera_record"]
    d = phase_dir("pera")
    trace = os.path.join(d, "peraswarm_trace.csv")
    if is_done("pera/record"):
        return
    os.makedirs(d, exist_ok=True)
    b = Broker()
    b.start("emqx")
    s = Sampler(BROKER_SSH, "pera_idle")
    time.sleep(60)                                   # broker alone, for the idle baseline
    s.stop(d)
    info = {"settings": ssh(BROKER_SSH, f"cat {PERA_DIR}/robot-library-java/src/resources/config/mqtt.properties | grep -v -i pass; "
                                         f"grep -v -i -E 'pass|secret|token|key' {PERA_DIR}/swarm-simulator/.env").stdout}
    s = Sampler(BROKER_SSH, "pera_running")
    try:
        info["clients"] = pera_up(b, p["warm_s"], "pera_record")
        info["metrics_before"] = b.metrics()
        info["record_start"] = time.time()
        r = sh(f"{MQB} record -broker {BROKER_HOST}:1883 -filter '#' -seconds {p['record_s']} -out {trace}.tmp",
               timeout=p["record_s"] + 120)
        info["record_end"] = time.time()
        info["record_out"] = r.stdout + r.stderr
        info["metrics_after"] = b.metrics()
        info["clients_after"] = pera_clients(b)
        pera_logs(d)
    finally:
        s.stop(d)
        pera_down()
        b.stop()
    json.dump(info, open(os.path.join(d, "record_meta.json"), "w"), indent=1)
    if os.path.exists(trace + ".tmp"):
        os.rename(trace + ".tmp", trace)
        n = sum(1 for _ in open(trace)) - 1
        log(f"pera_record: {n} messages in {p['record_s']} s ({n / p['record_s']:.1f} msg/s)")
        mark_done("pera/record")

def ph_pera_trace():
    """Record the topics, QoS levels and sizes of PeraSwarm's messages (the channel prefix v1/)."""
    p = PLAN["pera_trace"]
    d = phase_dir("pera")
    trace = os.path.join(d, "peraswarm_trace_v1.csv")
    if is_done("pera/trace"):
        return
    os.makedirs(d, exist_ok=True)
    b = Broker()
    b.start("emqx")
    info = {}
    try:
        info["clients"] = pera_up(b, p["warm_s"], "pera_trace")
        info["metrics_before"] = b.metrics()
        info["record_start"] = time.time()
        r = sh(f"{MQB} record -broker {BROKER_HOST}:1883 -filter '{p['filter']}' -seconds {p['record_s']} -out {trace}.tmp",
               timeout=p["record_s"] + 120)
        info["record_end"] = time.time()
        info["record_out"] = r.stdout + r.stderr
        info["metrics_after"] = b.metrics()
    finally:
        pera_down()
        b.stop()
    json.dump(info, open(os.path.join(d, "trace_meta.json"), "w"), indent=1)
    n = sum(1 for _ in open(trace + ".tmp")) - 1 if os.path.exists(trace + ".tmp") else 0
    log(f"pera_trace: {n} messages in {p['record_s']} s ({n / p['record_s']:.1f} msg/s)")
    if n > 0:
        os.rename(trace + ".tmp", trace)
        mark_done("pera/trace")

def ph_coloc_pera():
    """The co-location cells of coloc_synth, with the real PeraSwarm stack running on the broker board."""
    p = PLAN["coloc_pera"]
    for load in ("none", "peraswarm"):
        def pre(rep, load=load):
            if load == "peraswarm":
                pera_up(Broker(), p["warm_s"], f"coloc_pera/{load}/r{rep}")
        def post(rep, load=load):
            if load == "peraswarm":
                pera_down()
        def mk(r, q):
            if r == 0:
                return base_cfg("", q, raw_logs=True, early_exit=False,
                                workloads=[burst_wl(PLAN["burst"]["publishers"], PLAN["burst"]["per_publisher"])])
            return base_cfg("", q, raw_logs=True, workloads=[paced(p["publishers"], r, p["warmup_s"], p["duration_s"])])
        try:
            sweep(f"coloc_pera/{load}", [("paced", p["paced_rate"]), ("burst", 0)], reps(p["reps"]),
                  mk=mk, pre_rep=pre, post_rep=post)
        finally:
            pera_down()

# ---- failover on two boards: one EMQX node per board, a TCP endpoint (lb.py) on the client host
class ClusterBroker(Broker):
    """Two EMQX nodes with host networking; the REST API is asked on whichever node answers."""
    def __init__(self, nodes):
        super().__init__(nodes[0][0], nodes[0][1])
        self.nodes, self.kind, self.limits = nodes, "cluster", "default"

    def api(self, path, method="GET", body=None):
        last = None
        for _, h in self.nodes:
            self.host, self.token = h, None
            try:
                return Broker.api(self, path, method, body)
            except Exception as e:
                last = e
        raise last

    def start_node(self, s, h, fresh=True):
        lim = PLAN["default_limits"]
        seeds = ",".join(f"emqx@{x}" for _, x in self.nodes)
        env = {"EMQX_NODE__NAME": f"emqx@{h}", "EMQX_NODE__COOKIE": "mqbench-cluster-cookie",
               "EMQX_CLUSTER__DISCOVERY_STRATEGY": "static", "EMQX_CLUSTER__STATIC__SEEDS": f"[{seeds}]",
               "EMQX_MQTT__MAX_INFLIGHT": lim["max_inflight"], "EMQX_MQTT__MAX_MQUEUE_LEN": lim["max_mqueue_len"],
               "EMQX_MQTT__MQUEUE_STORE_QOS0": "true", "EMQX_API_KEY__BOOTSTRAP_FILE": "/opt/emqx/etc/mqb_api_key.conf",
               "EMQX_LOG__CONSOLE__LEVEL": getattr(self, "log_level", "warning")}
        env.update(getattr(self, "extra_env", {}))
        envs = " ".join(f"-e {shlex.quote(f'{k}={v}')}" for k, v in env.items())
        if fresh:
            ssh(s, "docker rm -f mqb-broker mqb-node >/dev/null 2>&1; true")
            r = ssh(s, f"docker run -d --name mqb-node --network host {getattr(self, 'docker_args', '')} {envs} "
                       f"-v $HOME/mqbench/api_key.conf:/opt/emqx/etc/mqb_api_key.conf:ro {EMQX_IMAGE}")
        else:
            r = ssh(s, "docker start mqb-node")
        if r.returncode != 0:
            raise RuntimeError(f"node start failed on {s}: {r.stderr.strip()[-300:]}")

    def start(self, kind="cluster", limits="default"):
        for s, h in self.nodes:
            self.start_node(s, h)
        if not self.healthy():
            raise RuntimeError("cluster did not form")

    def running(self):
        try:
            return sorted(n["node"] for n in self.api("nodes") if n.get("node_status") == "running")
        except Exception:
            return []

    def own_view(self, h):
        """Running nodes as the node at host h itself reports them."""
        self.host, self.token = h, None
        try:
            return sorted(n["node"] for n in Broker.api(self, "nodes") if n.get("node_status") == "running")
        except Exception:
            return []

    def healthy(self, timeout=300):
        """Every node, asked directly, reports all nodes running (twice, 5 s apart)."""
        t0, ok = time.time(), 0
        while time.time() - t0 < timeout:
            if all(len(self.own_view(h)) >= len(self.nodes) for _, h in self.nodes):
                ok += 1
                if ok >= 2:
                    time.sleep(10)
                    return True
            else:
                ok = 0
            time.sleep(5)
        return False

    def stop(self):
        for s, _ in self.nodes:
            ssh(s, "docker rm -f mqb-node >/dev/null 2>&1; true")

def ph_failover_board():
    p = PLAN["failover_board"]
    if not NODE2_SSH:
        log("failover_board: SKIPPED (NODE2_SSH not set)")
        return
    nodes = [(BROKER_SSH, BROKER_HOST), (NODE2_SSH, NODE2_SSH.split("@")[-1])]
    ssh_of = {f"emqx@{h}": s for s, h in nodes}
    keyfile = os.path.join(RES, "api_key.conf")
    os.makedirs(RES, exist_ok=True)
    open(keyfile, "w").write(f"{API_KEY}:{API_SECRET}\n")
    for s, _ in nodes:
        ssh(s, f"mkdir -p {REMOTE_DIR}")
        scp_to(s, keyfile, f"{REMOTE_DIR}/api_key.conf")
        ssh(s, f"docker image inspect {EMQX_IMAGE} >/dev/null 2>&1 || docker pull -q {EMQX_IMAGE}", timeout=1800)
    Broker().stop()
    cl = ClusterBroker(nodes)
    os.makedirs(phase_dir("failover"), exist_ok=True)
    lb_log = phase_dir("failover", "lb.log")
    lb_addr = f"127.0.0.1:{p['lb_port']}"
    for mode in p["modes"]:
        for q in (0, 1, 2):
            keys = [f"failover/{mode}/q{q}/t{t}" for t in range(1, reps(p["trials"]) + 1)]
            if all(is_done(k) for k in keys):
                continue
            if not p.get("fresh_each_trial"):
                log(f"failover_board: {mode} QoS {q}: starting a fresh two-node cluster")
                cl.start()
            for t in range(1, reps(p["trials"]) + 1):
                key = f"failover/{mode}/q{q}/t{t}"
                if is_done(key):
                    continue
                if p.get("fresh_each_trial"):
                    t_start = time.time()
                    try:
                        cl.start()                   # a new cluster for every trial: no state carried over
                    except RuntimeError as e:
                        log(f"failover_board: {key}: {e}; skipping trial")
                        continue
                    log(f"failover_board: {key}: fresh cluster ready after {time.time() - t_start:.0f} s")
                elif not cl.healthy():
                    log("failover_board: cluster not healthy after 300 s; skipping trial")
                    continue
                json.dump({"nodes": {h: cl.own_view(h) for _, h in nodes}, "image": EMQX_IMAGE, "endpoint": lb_addr},
                          open(phase_dir("failover", f"cluster_{mode}_q{q}_t{t}.json"), "w"))
                stop_idx = t % 2                       # alternate the board that is stopped
                first = stop_idx if mode == "paced_sub" else 1 - stop_idx   # where the subscriber should land
                lb = subprocess.Popen([sys.executable, os.path.join(KIT, "lb.py"), str(p["lb_port"]), str(first), lb_log]
                                      + [f"{h}:1883" for _, h in nodes])
                time.sleep(1)
                stop = {"mode": mode, "lb_first": nodes[first][1]}

                def on_event(ev, meta, mode=mode, stop=stop):
                    if stop.get("planned") or ev[0] != "release":
                        return
                    at = int(ev[1]) / 1e9 + p["stop_at_s"]
                    stop["planned"] = at

                    def do_stop():
                        time.sleep(max(0, at - time.time()))
                        try:
                            sub = cl.api(f"clients/sub-{meta.get('run_id', '')}-0")
                            stop["sub_node"] = sub.get("node") if isinstance(sub, dict) else None
                        except Exception:
                            stop["sub_node"] = None
                        names = [f"emqx@{h}" for _, h in nodes]
                        if stop["sub_node"] in names:
                            tgt = stop["sub_node"] if mode == "paced_sub" else [n for n in names if n != stop["sub_node"]][0]
                        else:
                            tgt = names[stop_idx]
                        stop["target"], stop["container"] = tgt, "mqb-node"
                        stop["issued_ns"] = time.time_ns()
                        r = ssh(ssh_of[tgt], "date +%s%N; docker stop -t 10 mqb-node >/dev/null; date +%s%N")
                        stop["returned_ns"] = time.time_ns()
                        stop["remote_ns"] = r.stdout.split()
                    threading.Thread(target=do_stop, daemon=True).start()

                wl = paced(p["publishers"], p.get("rate", p["publishers"]), 0, p["duration_s"])
                mq = base_cfg(lb_addr, q, bind_ip="", raw_logs=True, early_exit=False,
                              clean_session=False, reconnect=True, drain_s=PLAN["drain_s"], workloads=[wl])

                def pre(meta, mq=mq):
                    meta["run_id"] = mq["run_id"]
                    meta["clock_nodes"] = {h: clock_probe(s) for s, h in nodes}

                try:
                    run_mqbench(key, phase_dir("failover", mode, f"q{q}", f"t{t}"), mq, cl, on_event=on_event,
                                hooks={"pre": pre, "post": lambda meta, stop=stop: meta.update({"stop": stop})})
                finally:
                    lb.terminate()
                    lb.wait()
                if not p.get("fresh_each_trial"):
                    if stop.get("target"):
                        cl.start_node(ssh_of[stop["target"]], stop["target"].split("@")[-1], fresh=False)
                    cl.healthy()
                time.sleep(10)
    cl.stop()

def ph_etsi_load():
    p = PLAN["etsi_load"]
    sweep("etsi_load", [(f"R{p['rate']}", p["rate"])], reps(p["reps"]),
          mk=lambda r, q: base_cfg("", q, workloads=[paced(p["publishers"], r, p["warmup_s"], p["duration_s"])]))

# ---- CoreMark on every host
def ph_coremark():
    key = "coremark"
    if is_done(key):
        return
    p = PLAN["coremark"]
    d = phase_dir("coremark")
    os.makedirs(d, exist_ok=True)
    cm = os.path.join(KIT, "coremark")
    hosts = [("broker", BROKER_SSH, p["runs_t1"], p["runs_t4"])]
    if NODE2_SSH:
        hosts.append(("node2", NODE2_SSH, p["runs_other"], p["runs_other"]))
    hosts.append(("client", None, p["runs_other"], p["runs_other"]))
    info = ("echo ==== uname; uname -a; echo ==== lscpu; lscpu; echo ==== governor; "
            "cat /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor 2>/dev/null; echo ==== maxfreq; "
            "cat /sys/devices/system/cpu/cpu*/cpufreq/cpuinfo_max_freq 2>/dev/null; echo ==== load; cat /proc/loadavg; "
            "echo ==== temp; cat /sys/class/thermal/thermal_zone*/temp 2>/dev/null; echo ==== docker; docker ps --format '{{.Names}}' 2>/dev/null")
    for name, h, n1, n4 in hosts:
        arch = (sh("uname -m") if h is None else ssh(h, "uname -m")).stdout.strip()
        suffix = {"aarch64": "arm64", "x86_64": "x86_64"}.get(arch, arch)
        out = [f"#### host {name} ({h or 'local'}) arch {arch}"]
        run = sh if h is None else (lambda c, h=h: ssh(h, c, timeout=900))
        if h is not None:
            ssh(h, "docker rm -f mqb-broker mqb-node >/dev/null 2>&1; true")
            for t in ("t1", "t4"):
                scp_to(h, os.path.join(cm, f"coremark-{suffix}-{t}"), f"/tmp/coremark-{t}")
            ssh(h, "chmod +x /tmp/coremark-t1 /tmp/coremark-t4")
            exe = "/tmp/coremark-"
        else:
            exe = os.path.join(cm, f"coremark-{suffix}-")
            os.chmod(exe + "t1", 0o755); os.chmod(exe + "t4", 0o755)
        out.append(run(info).stdout)
        for t, n in (("t1", n1), ("t4", n4)):
            for i in range(1, n + 1):
                c = (f"(sleep 6; echo ==== freq_mid; cat /sys/devices/system/cpu/cpu*/cpufreq/scaling_cur_freq 2>/dev/null) & "
                     f"echo '#### run {t} {i}'; {exe}{t} {p['args']}; wait")
                r = run(c)
                out.append(r.stdout + r.stderr)
                m = re.search(r"Iterations/Sec\s*:\s*([\d.]+)", r.stdout)
                log(f"coremark: {name} {t} run {i}: {m.group(1) if m else 'n/a'} iterations/s"
                    f"{'' if 'Correct operation validated' in r.stdout else ' (NOT validated)'}")
        out.append(run("echo ==== temp_after; cat /sys/class/thermal/thermal_zone*/temp 2>/dev/null").stdout)
        open(os.path.join(d, f"{name}.txt"), "w").write("\n".join(out))
    mark_done(key)
    log("coremark: done")

# ---- the preliminary measurements' Python burst, re-implemented (pyburst.py), with the broker's counters
PYB = os.path.join(KIT, "pyburst.py")

def pyb_run(key, outdir, q, b, arm, pub_ssh=None):
    p = PLAN["pyburst"]
    if is_done(key):
        return
    if os.path.isdir(outdir):
        shutil.rmtree(outdir)
    os.makedirs(outdir)
    rid = re.sub(r"[^A-Za-z0-9]", "", key)[-24:] + format(random.getrandbits(24), "06x")
    topic = f"pyb/{arm}/{rid}"
    meta = {"key": key, "arm": arm, "qos": q, "topic": topic, "started": time.time(), "broker_kind": b.kind,
            "broker_limits": b.limits, "clock": clock_probe(b.ssh_host), "plan": p, "host": platform.node(),
            "pub_ssh": pub_ssh, "clock_pub_host": clock_probe(pub_ssh) if pub_ssh else None}
    meta["tcp_client_before"] = tcp_counters_local()
    meta["tcp_broker_before"] = tcp_counters_remote(b.ssh_host)
    meta["metrics_before"] = b.metrics()
    ready, stopf, prog = (os.path.join(outdir, x) for x in ("sub.ready", "sub.stop", "sub.progress"))
    common = ["--host", BROKER_HOST, "--qos", str(q), "--topic", topic, "--out", outdir]
    sub = subprocess.Popen([sys.executable, PYB, "sub"] + common + ["--ready", ready, "--stop", stopf, "--progress", prog],
                           stdout=open(os.path.join(outdir, "sub.out"), "w"), stderr=subprocess.STDOUT)
    t0 = time.time()
    while not os.path.exists(ready) and time.time() - t0 < 60 and sub.poll() is None:
        time.sleep(0.2)
    if not os.path.exists(ready):
        sub.kill()
        log(f"  FAILED {key}: subscriber not ready")
        return
    pargs = ["--n", str(p["n"]), "--budget", str(p["budget_s"]), "--linger", str(p["linger_s"])]
    try:
        if pub_ssh is None:
            r = subprocess.run([sys.executable, PYB, "pub"] + common + pargs, capture_output=True, text=True, timeout=900)
        else:                                    # publishers on another host; its files are copied back
            rdir = f"pyb_split/{rid}"
            rc = ["--host", BROKER_HOST, "--qos", str(q), "--topic", topic, "--out", rdir] + pargs
            r = ssh(pub_ssh, f"cd ~ && rm -rf {rdir} && python3 mqbench-kit/pyburst.py pub " + " ".join(shlex.quote(x) for x in rc), timeout=900)
            for f in ("pub.csv.gz", "pub_summary.json"):
                scp_from(pub_ssh, f"{rdir}/{f}", os.path.join(outdir, f))
            ssh(pub_ssh, f"rm -rf ~/{rdir}")
        meta["pub_returncode"], meta["pub_stdout"], meta["pub_stderr"] = r.returncode, r.stdout[-2000:], r.stderr[-4000:]
    except subprocess.TimeoutExpired:
        meta["pub_returncode"] = "timeout"
    # drain: until the subscriber's count is unchanged for quiet_s, at most drain_max_s
    t0, last, t_last = time.time(), -1, time.time()
    while time.time() - t0 < p["drain_max_s"]:
        try:
            n = int(open(prog).read() or 0)
        except (OSError, ValueError):
            n = last
        if n != last:
            last, t_last = n, time.time()
        elif time.time() - t_last >= p["quiet_s"]:
            break
        time.sleep(0.25)
    meta["drain_s"] = time.time() - t0
    open(stopf, "w").close()
    try:
        sub.wait(120)
    except subprocess.TimeoutExpired:
        sub.kill()
    meta["sub_returncode"] = sub.returncode
    meta["metrics_after"] = b.metrics()
    meta["stats_after"] = b.stats()
    meta["tcp_broker_after"] = tcp_counters_remote(b.ssh_host)
    meta["tcp_client_after"] = tcp_counters_local()
    meta["finished"] = time.time()
    json.dump(meta, open(os.path.join(outdir, "meta.json"), "w"), indent=1)
    try:
        ps = json.load(open(os.path.join(outdir, "pub_summary.json")))
        ss = json.load(open(os.path.join(outdir, "sub_summary.json")))
    except (OSError, ValueError) as e:
        log(f"  FAILED {key}: {e!r} {meta.get('pub_stderr', '')[-300:]}")
        return
    mb, ma = meta["metrics_before"], meta["metrics_after"]
    dm = lambda k: (ma.get(k, 0) - mb.get(k, 0)) if isinstance(ma.get(k), int) and isinstance(mb.get(k), int) else "n/a"
    log(f"  {key}: sent {ps['sent']} acked {ps['onpublish']} broker-recv {dm('messages.received')} "
        f"queue_full {dm('delivery.dropped.queue_full')} sub-unique {ss['unique']} dups {ss['duplicates']} "
        f"lost {ps['sent'] - ss['unique']} dur {ps['duration_s']:.3f} s connack-missing {ps['connack_missing']}")
    mark_done(key)

def ph_pyburst():
    p = PLAN["pyburst"]
    arm = re.sub(r"[^A-Za-z0-9_-]", "", cfg("PYB_ARM", platform.node())) or "host"
    phase = f"pyburst/{arm}"
    b = Broker()
    for rep in range(1, reps(p["reps"]) + 1):
        keys = [f"{phase}/q{q}/r{rep}" for q in (0, 1, 2)]
        if all(is_done(k) for k in keys):
            continue
        log(f"{phase}: rep {rep} (restarting emqx, default limits)")
        b.start("emqx", "default")
        smp = Sampler(BROKER_SSH, f"pyburst_{arm}_r{rep}")
        try:
            for q in qos_order(zlib.crc32(f"{phase}/{rep}".encode())):
                pyb_run(f"{phase}/q{q}/r{rep}", phase_dir(phase, f"q{q}", f"r{rep}"), q, b, arm)
                time.sleep(5)
        finally:
            smp.stop(phase_dir(phase, "_sampler"))
    b.stop()

# ---- the mqbench burst, generated on this host (PC) instead of the Zero 2W
def ph_burst_pc():
    p = PLAN["burst"]
    sweep("burst_pc", [("default", None)], reps(PLAN["burst_pc"]["reps"]), bind="",
          mk=lambda _, q: base_cfg("", q, raw_logs=True, early_exit=False, workloads=[burst_wl(p["publishers"], p["per_publisher"])]))

# ---- failover diagnostics (logs, endpoint byte counts, client list after the stop)
def cluster_snapshot(cl, nodes, path):
    snap = {"t_ns": time.time_ns(), "nodes": {}}
    for _, h in nodes:
        v = {}
        cl.host, cl.token = h, None
        try:
            v["nodes"] = Broker.api(cl, "nodes")
        except Exception as e:
            v["error"] = repr(e)
            snap["nodes"][h] = v
            continue
        clients, page = [], 1
        try:
            while page <= 20:
                r = Broker.api(cl, f"clients?page={page}&limit=1000")
                clients += r.get("data", [])
                if not r.get("meta", {}).get("hasnext"):
                    break
                page += 1
        except Exception as e:
            v["clients_error"] = repr(e)
        v["clients"] = clients
        for k in ("stats", "metrics"):
            try:
                v[k] = Broker.api(cl, f"{k}?aggregate=false")
            except Exception as e:
                v[k + "_error"] = repr(e)
        snap["nodes"][h] = v
    with open(path, "w") as f:
        json.dump(snap, f)

def ph_failover_diag():
    failover_arms("failover_diag", PLAN["failover_diag"], "info", "")

def ph_failover_fix():
    p = PLAN["failover_fix"]
    failover_arms("failover_fix", p, p["log_level"], p["docker_args"])

def failover_arms(phase, p, log_level, docker_args):
    if not NODE2_SSH:
        log(f"{phase}: SKIPPED (NODE2_SSH not set)")
        return
    nodes = [(BROKER_SSH, BROKER_HOST), (NODE2_SSH, NODE2_SSH.split("@")[-1])]
    ssh_of = {f"emqx@{h}": s for s, h in nodes}
    keyfile = os.path.join(RES, "api_key.conf")
    os.makedirs(RES, exist_ok=True)
    open(keyfile, "w").write(f"{API_KEY}:{API_SECRET}\n")
    for s, _ in nodes:
        ssh(s, f"mkdir -p {REMOTE_DIR}/out")
        scp_to(s, keyfile, f"{REMOTE_DIR}/api_key.conf")
        scp_to(s, os.path.join(KIT, "remote", "sampler.py"), f"{REMOTE_DIR}/sampler.py")
        ssh(s, f"docker image inspect {EMQX_IMAGE} >/dev/null 2>&1 || docker pull -q {EMQX_IMAGE}", timeout=1800)
        ssh(s, "docker rm -f mqb-broker mqb-node >/dev/null 2>&1; true")
    lb_addr = f"127.0.0.1:{p['lb_port']}"
    for arm, q, how, extra, ntr, stop_idx, *opt in p["arms"]:
        sub_on_stopped = bool(opt and opt[0])
        failed_starts = 0
        for t in range(1, ntr + 1):
            key = f"{phase}/{arm}/t{t}"
            if is_done(key):
                continue
            d = phase_dir(phase, arm, f"t{t}")
            os.makedirs(d, exist_ok=True)
            cl = ClusterBroker(nodes)
            cl.log_level, cl.extra_env = log_level, dict({"EMQX_LOG__CONSOLE__ENABLE": "true"}, **extra)
            cl.docker_args = docker_args
            t_start = time.time()
            try:
                cl.start()
            except RuntimeError as e:
                log(f"{phase}: {key}: {e}; skipping trial")
                for s, h in nodes:
                    open(os.path.join(d, f"startfail_{h}.log"), "w").write(ssh(s, "docker logs --timestamps mqb-node 2>&1 | tail -400").stdout)
                failed_starts += 1
                if failed_starts >= 1 and t == 1:
                    log(f"{phase}: {arm}: first cluster start failed; skipping this arm")
                    break
                continue
            limits = {h: ssh(s, "docker exec mqb-node sh -c 'ulimit -n; ulimit -Hn; grep -i \"open files\" /proc/1/limits'").stdout.split()
                      for s, h in nodes}
            log(f"{phase}: {key}: fresh cluster ready after {time.time() - t_start:.0f} s ({how}, QoS {q}, "
                f"{extra or 'defaults'}{', ' + docker_args if docker_args else ''}; nofile {[v[:2] for v in limits.values()]})")
            json.dump({"nodes": {h: cl.own_view(h) for _, h in nodes}, "image": EMQX_IMAGE, "endpoint": lb_addr,
                       "extra_env": extra, "log_level": log_level, "stop_how": how, "docker_args": docker_args,
                       "container_nofile": limits},
                      open(os.path.join(d, "cluster.json"), "w"))
            first = stop_idx if sub_on_stopped else 1 - stop_idx   # the subscriber's node (first connection)
            lb = subprocess.Popen([sys.executable, os.path.join(KIT, "lb_diag.py"), str(p["lb_port"]), str(first),
                                   os.path.join(d, "lb.log")] + [f"{h}:1883" for _, h in nodes])
            smps = [Sampler(s, f"fdiag_{arm}_t{t}_{h.replace('.', '_')}") for s, h in nodes]
            time.sleep(1)
            stop = {"arm": arm, "how": how, "lb_first": nodes[first][1], "sub_on_stopped": sub_on_stopped}

            def on_event(ev, meta, stop=stop, how=how, stop_idx=stop_idx, d=d):
                if stop.get("planned") or ev[0] != "release":
                    return
                at = int(ev[1]) / 1e9 + p["stop_at_s"]
                stop["planned"] = at

                def do_stop():
                    time.sleep(max(0, at - time.time()))
                    try:
                        sub = cl.api(f"clients/sub-{meta.get('run_id', '')}-0")
                        stop["sub_node"] = sub.get("node") if isinstance(sub, dict) else None
                    except Exception:
                        stop["sub_node"] = None
                    tgt = f"emqx@{nodes[stop_idx][1]}"
                    stop["target"], stop["container"] = tgt, "mqb-node"
                    stop["issued_ns"] = time.time_ns()
                    cmd = "docker stop -t 10 mqb-node" if how == "stop" else "docker kill mqb-node"
                    r = ssh(ssh_of[tgt], f"date +%s%N; {cmd} >/dev/null; date +%s%N")
                    stop["returned_ns"] = time.time_ns()
                    stop["remote_ns"] = r.stdout.split()
                    time.sleep(max(0, at + p["snapshot_after_s"] - time.time()))
                    try:
                        cluster_snapshot(cl, nodes, os.path.join(d, "snapshot_stop+%ds.json" % p["snapshot_after_s"]))
                        stop["snapshot_ns"] = time.time_ns()
                    except Exception as e:
                        stop["snapshot_error"] = repr(e)
                threading.Thread(target=do_stop, daemon=True).start()

            wl = paced(p["publishers"], p["rate"], 0, p["duration_s"])
            mq = base_cfg(lb_addr, q, bind_ip="", raw_logs=True, early_exit=False,
                          clean_session=False, reconnect=True, drain_s=PLAN["drain_s"], workloads=[wl])

            def pre(meta, mq=mq):
                meta["run_id"] = mq["run_id"]
                meta["clock_nodes"] = {h: clock_probe(s) for s, h in nodes}

            try:
                run_mqbench(key, os.path.join(d, "run"), mq, cl, on_event=on_event,   # run_mqbench empties its folder
                            hooks={"pre": pre, "post": lambda meta, stop=stop: meta.update({"stop": stop})})
            finally:
                lb.terminate()
                lb.wait()
                try:
                    cluster_snapshot(cl, nodes, os.path.join(d, "snapshot_end.json"))
                except Exception as e:
                    log(f"{phase}: {key}: end snapshot failed: {e!r}")
                for smp in smps:
                    try:
                        smp.stop(d)
                    except Exception:
                        pass
                for s, h in nodes:
                    open(os.path.join(d, f"emqx_{h}.log"), "w").write(
                        ssh(s, "docker logs --timestamps mqb-node 2>&1", timeout=300).stdout)
                    open(os.path.join(d, f"state_{h}.txt"), "w").write(
                        ssh(s, "docker inspect --format '{{json .State}} restarts={{.RestartCount}}' mqb-node 2>&1; "
                               "date +%s%N; uptime; free -m; cat /proc/loadavg").stdout)
                cl.stop()
            time.sleep(5)

# ---- descriptor limits of the brokers' containers, and the Docker versions behind them
def ph_limits():
    key = "limits"
    if is_done(key):
        return
    d = phase_dir("limits")
    os.makedirs(d, exist_ok=True)
    c = ("echo ==== host; hostname; uname -r; . /etc/os-release; echo $PRETTY_NAME; echo ==== docker; "
         "docker version --format 'server {{.Server.Version}} client {{.Client.Version}}' 2>&1; "
         "containerd --version 2>&1; runc --version 2>&1 | head -1; "
         "echo ==== systemd; systemctl show docker containerd -p Id -p LimitNOFILE -p LimitNOFILESoft 2>&1; "
         "echo ==== daemon.json; cat /etc/docker/daemon.json 2>&1; "
         f"echo ==== container; docker run --rm --entrypoint sh {EMQX_IMAGE} -c 'ulimit -n; ulimit -Hn' 2>&1; "
         "echo ==== shell; ulimit -n; ulimit -Hn; cat /proc/sys/fs/file-max")
    for name, h in (("zero3", BROKER_SSH), ("zero2w", NODE2_SSH)):
        if not h:
            continue
        out = ssh(h, c, timeout=300).stdout
        open(os.path.join(d, f"{name}.txt"), "w").write(out)
        m = re.search(r"==== container\n(\S+)\n(\S+)", out)
        v = re.search(r"server (\S+)", out)
        cd = re.search(r"containerd \S+ (v?[\d.]+)", out)
        log(f"limits: {name}: docker {v.group(1) if v else '?'}, containerd {cd.group(1) if cd else '?'}, "
            f"EMQX container nofile soft/hard {m.groups() if m else '?'}")
    mark_done(key)

def ph_pyburst_split():
    if not NODE2_SSH:
        log("pyburst_split: SKIPPED (NODE2_SSH not set)")
        return
    arm = "z2wpub_pcsub"
    phase = f"pyburst/{arm}"
    b = Broker()
    ssh(NODE2_SSH, "docker rm -f mqb-node >/dev/null 2>&1; mkdir -p ~/pyb_split; true")
    for rep in range(1, reps(PLAN["pyburst_split"]["reps"]) + 1):
        keys = [f"{phase}/q{q}/r{rep}" for q in (0, 1, 2)]
        if all(is_done(k) for k in keys):
            continue
        log(f"{phase}: rep {rep} (restarting emqx, default limits; publishers on {NODE2_SSH}, subscriber here)")
        b.start("emqx", "default")
        smp = Sampler(BROKER_SSH, f"pyburst_{arm}_r{rep}")
        try:
            for q in qos_order(zlib.crc32(f"{phase}/{rep}".encode())):
                pyb_run(f"{phase}/q{q}/r{rep}", phase_dir(phase, f"q{q}", f"r{rep}"), q, b, arm, pub_ssh=NODE2_SSH)
                time.sleep(5)
        finally:
            smp.stop(phase_dir(phase, "_sampler"))
    b.stop()

PHASES = {k: globals()["ph_" + k] for k in ORDER}

# ---------------------------------------------------------------- check / testbed
def check():
    ok = True
    def chk(name, cond, hint=""):
        nonlocal ok
        print(f"  [{'ok' if cond else 'FAIL'}] {name}" + ("" if cond else f"  -> {hint}"))
        ok &= bool(cond)
    print("Preflight")
    chk("mqbench binary for this CPU", os.access(MQB, os.X_OK), f"missing {MQB}")
    chk("BROKER_SSH set", bool(BROKER_SSH), "edit config.env")
    r = ssh(BROKER_SSH, "echo ok") if BROKER_SSH else None
    chk("ssh to broker host", r and r.stdout.strip() == "ok", "run ./setup.sh first")
    chk("docker on broker host", ssh(BROKER_SSH, "docker info >/dev/null 2>&1 && echo ok").stdout.strip() == "ok", "add user to docker group")
    chk("python3 on broker host", ssh(BROKER_SSH, "python3 -c 'print(1)'").stdout.strip() == "1")
    chk("iperf3 (client)", shutil.which("iperf3") is not None, "sudo apt install iperf3")
    rt = sh(f"ip route get {BROKER_HOST}").stdout
    chk(f"route to broker via {CLIENT_WIFI}", f"dev {CLIENT_WIFI}" in rt, f"route is: {rt.strip()}")
    if BG_SSH:
        chk("ssh to background-traffic host", ssh(BG_SSH, "iperf3 --version >/dev/null && echo ok").stdout.strip() == "ok", "install iperf3 there")
    if NODE2_SSH:
        chk("ssh to second Orange Pi", ssh(NODE2_SSH, "docker info >/dev/null 2>&1 && echo ok").stdout.strip() == "ok")
    # deploy remote helpers and pull images
    ssh(BROKER_SSH, f"mkdir -p {REMOTE_DIR}/out")
    for f in ("sampler.py", "mosquitto.conf"):
        scp_to(BROKER_SSH, os.path.join(KIT, "remote", f), f"{REMOTE_DIR}/{f}")
    keyfile = os.path.join(RES, "api_key.conf")
    os.makedirs(RES, exist_ok=True)
    open(keyfile, "w").write(f"{API_KEY}:{API_SECRET}\n")
    scp_to(BROKER_SSH, keyfile, f"{REMOTE_DIR}/api_key.conf")
    shutil.copy(keyfile, os.path.join(KIT, "remote", "api_key.conf"))
    for img in (EMQX_IMAGE,):
        r = ssh(BROKER_SSH, f"docker pull -q {img} || docker image inspect {img} >/dev/null", timeout=1800)
        chk(f"pull {img}", r.returncode == 0, r.stderr.strip()[-200:])
    if NODE2_SSH:
        ssh(NODE2_SSH, f"docker pull -q {EMQX_IMAGE}", timeout=1800)
    b = Broker()
    try:
        b.start("emqx")
        chk("EMQX starts and API answers", "messages.received" in json.dumps(b.metrics()), "see run.log")
        mq = base_cfg(f"{BROKER_HOST}:1883", 1, bind_ip=wifi_bind(), drain_s=5,
                      workloads=[paced(10, 200, 0, 3)])
        st = state(); st["done"] = [k for k in st["done"] if not k.startswith("check/")]; json.dump(st, open(STATE_PATH, "w"))
        s = run_mqbench("check/smoke", phase_dir("check", "smoke"), mq, b)
        chk("smoke test: 600 QoS1 messages delivered", s and s["workloads"][0]["UniqueRecv"][0] == s["workloads"][0]["Sent"])
    finally:
        b.stop()
    testbed()
    print("\nAll checks passed." if ok else "\nFix the FAIL items, then run check again.")
    return ok

def testbed():
    d = phase_dir("testbed")
    os.makedirs(d, exist_ok=True)
    cmds = {
        "uname": "uname -a", "os": "cat /etc/os-release", "cpu": "lscpu", "mem": "free -m",
        "docker": "docker version --format '{{.Server.Version}}' 2>/dev/null", "ip": "ip -br addr",
        "iw_dev": "iw dev", "iw_link": "iw dev {wifi} link", "iw_info": "iw dev {wifi} info",
        "scan": "sudo -n iw dev {wifi} scan 2>/dev/null | grep -E '^BSS|freq:|signal:|SSID:|primary channel'",
        "ethtool": "sudo -n ethtool {eth} 2>/dev/null | grep -E 'Speed|Duplex|Link detected'",
        "chrony": "chronyc tracking 2>/dev/null; chronyc sources 2>/dev/null",
        "services": "systemctl list-units --type=service --state=running --no-pager --plain 2>/dev/null | head -80",
        "top": "top -b -n 1 | head -25", "kernel_net": "sysctl net.core.rmem_max net.core.wmem_max net.ipv4.tcp_congestion_control 2>/dev/null",
        "tcpdump": "tcpdump --version 2>&1 | head -2", "python": "python3 --version", "containers": "docker ps -a 2>/dev/null",
    }
    hosts = [("client", None, CLIENT_WIFI, CLIENT_ETH), ("broker", BROKER_SSH, BROKER_WIFI, BROKER_ETH)]
    if BG_SSH:
        hosts.append(("bg", BG_SSH, cfg("BG_WIFI_IFACE", "wlan0"), "eth0"))
    if NODE2_SSH:
        hosts.append(("node2", NODE2_SSH, BROKER_WIFI, BROKER_ETH))
    for name, h, wifi, eth in hosts:
        with open(os.path.join(d, f"{name}.txt"), "w") as f:
            for k, c in cmds.items():
                c = c.format(wifi=wifi, eth=eth)
                r = sh(c) if h is None else ssh(h, c)
                f.write(f"===== {k}: {c}\n{r.stdout}{r.stderr}\n")
    with open(os.path.join(d, "kit.txt"), "w") as f:
        f.write(sh(f"{MQB} version").stdout)
        f.write(json.dumps({k: v for k, v in C.items() if "PASS" not in k and "SECRET" not in k}, indent=1))
        f.write("\nPLAN=" + json.dumps(PLAN, indent=1))
        f.write(f"\nping:\n{sh(f'ping -c 20 -i 0.2 {BROKER_HOST}').stdout}")
    log(f"testbed description written to {d}")

def estimate():
    p = PLAN
    t = {}
    t["overhead"] = p["overhead"]["seconds"] + 60
    t["baseline"] = reps(p["baseline"]["reps"]) * (60 + 3 * 45)
    t["burst"] = reps(p["burst"]["reps"]) * (60 + 3 * 55)
    t["paced_burst"] = reps(p["paced_burst"]["reps"]) * (60 + 3 * 65)
    t["burst_raised"] = t["burst"]
    t["rate"] = reps(p["rate"]["reps"]) * (60 + len(p["rate"]["rates"]) * 3 * 85)
    t["pubs"] = reps(p["pubs"]["reps"]) * (60 + len(p["pubs"]["counts"]) * 3 * 90)
    t["payload_sweep"] = reps(p["payload_sweep"]["reps"]) * (60 + len(p["payload_sweep"]["sizes"]) * 3 * 85)
    t["fanout"] = reps(p["fanout"]["reps"]) * (60 + 4 * 3 * 85)
    t["decomp"] = reps(p["decomp"]["reps"]) * (60 + 4 * 3 * 110)
    t["network"] = 4 * reps(p["network"]["reps"]) * (60 + 3 * 85)
    t["brokers"] = 3 * reps(p["brokers"]["reps"]) * (60 + 3 * 85 * 3 + 3 * 55)
    t["coloc"] = p["coloc"]["record_s"] + 2 * reps(p["coloc"]["reps"]) * (p["coloc"]["run_s"] + p["coloc"]["warm_s"] + 240)
    t["failover"] = 2 * 3 * reps(p["failover"]["trials"]) * 130
    t["coloc_synth"] = 3 * reps(p["coloc_synth"]["reps"]) * (60 + 3 * 85 + 3 * 55)
    t["cpubench"] = 4 * p["cpubench"]["seconds"] + 60
    t["rate_window"] = reps(p["rate_window"]["reps"]) * (60 + len(p["rate_window"]["rates"]) * 3 * 55)
    t["burst_raisedfs"] = reps(p["burst_raisedfs"]["reps"]) * (60 + 3 * 45)
    t["brokers_board"] = 2 * reps(p["brokers_board"]["reps"]) * (60 + 3 * 55 * 3 + 3 * 45)
    t["wifi_bg_ext"] = reps(p["wifi_bg_ext"]["reps"]) * (60 + 3 * 45 * len(p["wifi_bg_ext"]["rates"]) + 3 * 45)
    t["pera_record"] = 60 + 60 + 240 + p["pera_record"]["warm_s"] + p["pera_record"]["record_s"]
    t["pera_trace"] = 60 + 240 + p["pera_trace"]["warm_s"] + p["pera_trace"]["record_s"]
    t["coloc_pera"] = 2 * reps(p["coloc_pera"]["reps"]) * (60 + 3 * (45 + 70)) + reps(p["coloc_pera"]["reps"]) * (240 + p["coloc_pera"]["warm_s"])
    t["failover_board"] = 6 * 90 + 2 * 3 * reps(p["failover_board"]["trials"]) * 110
    t["endurance"] = 60 + 3 * (p["endurance"]["duration_s"] + p["endurance"]["warmup_s"] + 40)
    t["loopback"] = reps(p["loopback"]["reps"]) * (60 + len(p["loopback"]["rates"]) * 3 * 45) + p["loopback"]["burst_reps"] * (60 + 3 * 40)
    t["etsi_load"] = reps(p["etsi_load"]["reps"]) * (60 + 3 * 660)
    t["coremark"] = 300
    t["pyburst"] = reps(p["pyburst"]["reps"]) * (60 + 3 * 50)
    t["burst_pc"] = reps(p["burst_pc"]["reps"]) * (60 + 3 * 55)
    t["failover_diag"] = sum(a[4] for a in p["failover_diag"]["arms"]) * 130
    t["failover_fix"] = sum(a[4] for a in p["failover_fix"]["arms"]) * 130
    t["pyburst_split"] = reps(p["pyburst_split"]["reps"]) * (60 + 3 * 55)
    t["limits"] = 60
    return t

# ---------------------------------------------------------------- package
def package():
    out = os.path.expanduser("~/mqbench-results.zip")
    n = 0
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for root, _, files in os.walk(RES):
            for f in files:
                if f.endswith(".pcap") or f == "api_key.conf":
                    continue
                full = os.path.join(root, f)
                z.write(full, os.path.relpath(full, os.path.dirname(RES)))
                n += 1
    print(f"wrote {out} ({n} files, {os.path.getsize(out) / 1e6:.0f} MB). Upload this file.")

def main():
    args = sys.argv[1:] or ["plan"]
    if args[0] == "plan":
        t = estimate()
        for k in ORDER:
            print(f"  {k:14s} {t[k] / 3600:5.1f} h")
        print(f"  {'total':14s} {sum(t.values()) / 3600:5.1f} h")
        return
    if args[0] == "check":
        check(); return
    if args[0] == "package":
        package(); return
    if args[0] == "testbed":
        testbed(); return
    todo = ORDER if args[0] == "all" else args
    for ph in todo:
        if ph not in PHASES:
            sys.exit(f"unknown phase {ph}; choose from {', '.join(ORDER)}")
    log(f"starting phases: {' '.join(todo)}")
    for ph in todo:
        log(f"=== phase {ph}")
        try:
            PHASES[ph]()
        except KeyboardInterrupt:
            log("interrupted; run the same command again to resume")
            raise
        except Exception as e:
            log(f"phase {ph} aborted: {e!r} (continuing with the next phase)")
            with open(os.path.join(RES, "errors.log"), "a") as f:
                import traceback
                f.write(f"--- {ph} {datetime.datetime.now()}\n{traceback.format_exc()}\n")
    log("finished. Now run:  python3 run.py package")

if __name__ == "__main__":
    main()
