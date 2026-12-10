#!/usr/bin/env python3
"""Resource sampler run on the broker host (Python 3 standard library only).

Every INTERVAL seconds it appends one JSON line with
  t        Unix time (s, broker-host clock)
  cpu      [busy, total] host jiffies from /proc/stat
  load     1/5/15-min load averages
  mem      [MemTotal, MemAvailable] (kB)
  tcp      selected /proc/net/snmp Tcp counters
  net      {iface: [rx_bytes, tx_bytes]}
  ctr      {container: [cpu_usage_usec, memory_bytes, inactive_file_bytes]}
  proc     {name: cpu ticks (utime+stime)} for processes named on the command line
It reads cgroup v2 files directly instead of calling `docker stats`, so its
own overhead stays small; that overhead is itself reported under proc.self.

usage: sampler.py OUT.jsonl INTERVAL_S [procname ...]
"""
import json, os, subprocess, sys, time

out_path = sys.argv[1]
interval = float(sys.argv[2]) if len(sys.argv) > 2 else 1.0
watch = sys.argv[3:]


def read(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return None


def containers():
    try:
        out = subprocess.run(["docker", "ps", "--no-trunc", "--format", "{{.ID}} {{.Names}}"],
                             capture_output=True, text=True, timeout=10).stdout
    except Exception:
        return {}
    res = {}
    for line in out.splitlines():
        cid, name = line.split(None, 1)
        for base in (f"/sys/fs/cgroup/system.slice/docker-{cid}.scope",
                     f"/sys/fs/cgroup/docker/{cid}"):
            if os.path.isdir(base):
                res[name] = ("v2", base)
                break
        else:
            v1c = f"/sys/fs/cgroup/cpuacct/docker/{cid}"
            v1m = f"/sys/fs/cgroup/memory/docker/{cid}"
            if os.path.isdir(v1c):
                res[name] = ("v1", (v1c, v1m))
    return res


def ctr_sample(kind, base):
    try:
        if kind == "v2":
            cpu = 0
            for line in read(base + "/cpu.stat").splitlines():
                k, v = line.split()
                if k == "usage_usec":
                    cpu = int(v)
            mem = int(read(base + "/memory.current"))
            inact = 0
            for line in read(base + "/memory.stat").splitlines():
                k, v = line.split()
                if k == "inactive_file":
                    inact = int(v)
            return [cpu, mem, inact]
        v1c, v1m = base
        cpu = int(read(v1c + "/cpuacct.usage")) // 1000
        mem = int(read(v1m + "/memory.usage_in_bytes"))
        inact = 0
        for line in read(v1m + "/memory.stat").splitlines():
            k, v = line.split()
            if k == "total_inactive_file":
                inact = int(v)
        return [cpu, mem, inact]
    except Exception:
        return None


def procs():
    res = {"self": 0}
    me = os.getpid()
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        st = read(f"/proc/{pid}/stat")
        if not st:
            continue
        name = st[st.index("(") + 1: st.rindex(")")]
        f = st[st.rindex(")") + 2:].split()
        ticks = int(f[11]) + int(f[12])
        if int(pid) == me:
            res["self"] = ticks
        elif name in watch:
            res[name] = res.get(name, 0) + ticks
    return res


def sample(cmap):
    s = {"t": time.time()}
    f = read("/proc/stat").splitlines()[0].split()[1:]
    v = [int(x) for x in f]
    s["cpu"] = [sum(v) - v[3] - v[4], sum(v)]
    s["ncpu"] = os.cpu_count()
    s["load"] = [float(x) for x in read("/proc/loadavg").split()[:3]]
    try:
        s["temp_mC"] = int(read("/sys/class/thermal/thermal_zone0/temp").strip())
        s["freq_khz"] = [int(read(f"/sys/devices/system/cpu/cpu{i}/cpufreq/scaling_cur_freq").strip()) for i in range(os.cpu_count() or 1)]
    except Exception:
        pass
    mi = {}
    for line in read("/proc/meminfo").splitlines():
        k, rest = line.split(":", 1)
        mi[k] = int(rest.split()[0])
    s["mem"] = [mi.get("MemTotal", 0), mi.get("MemAvailable", 0)]
    lines = [l.split() for l in read("/proc/net/snmp").splitlines() if l.startswith("Tcp:")]
    if len(lines) == 2:
        d = dict(zip(lines[0][1:], lines[1][1:]))
        s["tcp"] = {k: int(d[k]) for k in ("RetransSegs", "OutSegs", "InSegs", "InErrs") if k in d}
    net = {}
    for line in read("/proc/net/dev").splitlines()[2:]:
        name, rest = line.split(":", 1)
        x = rest.split()
        net[name.strip()] = [int(x[0]), int(x[8])]
    s["net"] = net
    s["ctr"] = {n: ctr_sample(k, b) for n, (k, b) in cmap.items()}
    s["proc"] = procs()
    return s


def main():
    cmap, last_scan = containers(), time.time()
    with open(out_path, "a") as out:
        nxt = time.time()
        while True:
            if time.time() - last_scan > 15:
                cmap, last_scan = containers(), time.time()
            out.write(json.dumps(sample(cmap)) + "\n")
            out.flush()
            nxt += interval
            time.sleep(max(0, nxt - time.time()))


if __name__ == "__main__":
    main()
