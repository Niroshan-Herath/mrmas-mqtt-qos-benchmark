#!/usr/bin/env python3
"""Re-implementation of the Python burst generator of the preliminary measurements (Section IV-I of
the paper), with per-message records, so that its loss can be compared with the broker's counters.
Requires paho-mqtt 1.6.1 (pip install paho-mqtt==1.6.1); a copy in ./vendor/paho is used if present.

  pyburst.py pub --host H --qos Q --topic T --out DIR [--n 1001] [--budget 1.0] [--linger 15]
  pyburst.py sub --host H --qos Q --topic T --out DIR --ready FILE --stop FILE

pub: 1001 paho-mqtt 1.6.1 clients in one process, each pre-connected (CONNACK observed) with its
own network-loop thread (loop_start); one barrier releases 1001 publishing threads, which call
publish() repeatedly until the 1-s wall-clock budget, counted from before the threads start,
expires. publish() enqueues and returns; paho's in-flight window stays at its default of 20.
The clients stay connected for --linger seconds so that PUBACK/PUBCOMP can arrive, then
disconnect. The 19-byte payload holds the send timestamp (int64 ns), the client index and a
per-client sequence number (two uint32) and 3 bytes of padding, so every message is identified
exactly. Records: publish-call time and on_publish time (QoS 0: written to the socket;
QoS 1/2: acknowledgement received) of every message.
sub: one paho client subscribed at the run's QoS logs the receive time of every message.
"""
import argparse, gzip, json, os, platform, resource, select, struct, sys, threading, time, uuid

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))
import paho.mqtt                     # noqa: E402  (vendored 1.6.1)
import paho.mqtt.client as mqtt      # noqa: E402

# paho-mqtt 1.6.1's network loop watches its two sockets with select.select(), which refuses file
# descriptors above 1023; 1001 threaded clients hold about 3000 (MQTT socket + wake-up socket pair).
# This replacement answers the same call with poll(), which has no such limit; nothing else changes.
class _PollSelect:
    @staticmethod
    def select(rlist, wlist, xlist, timeout=None):
        p, objs = select.poll(), {}
        for objlist, mask in ((rlist, select.POLLIN | select.POLLPRI), (wlist, select.POLLOUT)):
            for o in objlist:
                fd = o.fileno()
                if fd < 0:
                    raise ValueError("negative file descriptor")
                objs.setdefault(fd, [o, 0])[1] |= mask
        for fd, (o, m) in objs.items():
            p.register(fd, m)
        ev = dict(p.poll(None if timeout is None else timeout * 1000.0))
        bad = select.POLLHUP | select.POLLERR | select.POLLNVAL
        r = [o for o in rlist if ev.get(o.fileno(), 0) & (select.POLLIN | select.POLLPRI | bad)]
        w = [o for o in wlist if ev.get(o.fileno(), 0) & (select.POLLOUT | bad)]
        return r, w, []


if os.environ.get("PYB_NO_POLL") != "1":
    mqtt.select = _PollSelect

PAD = b"pad"
FMT = ">qII"                          # 8 + 4 + 4 = 16 bytes, + 3 bytes padding = 19 bytes


def raise_nofile():
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    except Exception:
        pass
    return resource.getrlimit(resource.RLIMIT_NOFILE)


def pub(a):
    nofile = raise_nofile()
    threading.stack_size(1 << 20)           # 2000 threads; memory only, no effect on behaviour
    n, q = a.n, a.qos
    onpub = [dict() for _ in range(n)]      # per client: mid -> on_publish time
    calls = [[] for _ in range(n)]          # per client: (seq, mid, t_call_ns, rc)
    clients, conn_ok = [], []

    def make(i):
        c = mqtt.Client(client_id=str(uuid.uuid4()), clean_session=True)
        ev = threading.Event()
        c.on_connect = lambda cl, ud, fl, rc, ev=ev: ev.set() if rc == 0 else None
        c.on_publish = lambda cl, ud, mid, i=i: onpub[i].__setitem__(mid, time.time_ns())
        return c, ev

    t_conn0 = time.time()
    for i in range(n):
        c, ev = make(i)
        c.connect(a.host, a.port, keepalive=60)
        c.loop_start()
        ok = ev.wait(a.connack_timeout)
        clients.append(c)
        conn_ok.append(ok)
    t_conn = time.time() - t_conn0
    if not all(conn_ok):
        print(f"WARNING: {conn_ok.count(False)} clients without CONNACK", file=sys.stderr)

    barrier = threading.Barrier(n)
    t0 = time.time()
    t0_ns = time.time_ns()

    def worker(i):
        c, out, seq = clients[i], calls[i], 0
        barrier.wait()
        while time.time() - t0 < a.budget:
            ts = time.time_ns()
            info = c.publish(a.topic, struct.pack(FMT, ts, i, seq) + PAD, qos=q)
            out.append((seq, info.mid, ts, info.rc))
            seq += 1

    th = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in th:
        t.start()
    for t in th:
        t.join()
    duration = time.time() - t0
    t_end_ns = time.time_ns()
    sent_calls = sum(len(x) for x in calls)
    t_lin = time.time()                     # wait for the last PUBACK/PUBCOMP (QoS 0: socket write)
    while time.time() - t_lin < a.linger and sum(len(d) for d in onpub) < sent_calls:
        time.sleep(0.1)
    linger_used = time.time() - t_lin
    time.sleep(0.5)
    for c in clients:
        c.disconnect()
    for c in clients:
        c.loop_stop()

    os.makedirs(a.out, exist_ok=True)
    sent = acked = rc_err = 0
    first = last = None
    with gzip.open(os.path.join(a.out, "pub.csv.gz"), "wt") as f:
        f.write("idx,seq,mid,t_call_ns,rc,t_onpub_ns\n")
        for i in range(n):
            for seq, mid, ts, rc in calls[i]:
                tp = onpub[i].get(mid)
                sent += 1
                rc_err += rc != 0
                if tp is not None:
                    acked += 1
                first = ts if first is None else min(first, ts)
                last = ts if last is None else max(last, ts)
                f.write(f"{i},{seq},{mid},{ts},{rc},{tp if tp is not None else ''}\n")
    summ = {"role": "pub", "host": platform.node(), "machine": platform.machine(), "python": platform.python_version(),
            "paho": paho.mqtt.__version__, "n": n, "qos": q, "topic": a.topic, "budget_s": a.budget, "linger_s": a.linger,
            "connect_s": t_conn, "connack_missing": conn_ok.count(False), "t0_ns": t0_ns, "t_end_ns": t_end_ns,
            "duration_s": duration, "sent": sent, "onpublish": acked, "publish_rc_errors": rc_err,
            "first_call_ns": first, "last_call_ns": last, "nofile": list(nofile), "payload_bytes": struct.calcsize(FMT) + len(PAD),
            "linger_used_s": linger_used, "select_shim": "poll" if mqtt.select is _PollSelect else "none",
            "cpu_user_s": resource.getrusage(resource.RUSAGE_SELF).ru_utime, "cpu_sys_s": resource.getrusage(resource.RUSAGE_SELF).ru_stime}
    json.dump(summ, open(os.path.join(a.out, "pub_summary.json"), "w"), indent=1)
    print(json.dumps({k: summ[k] for k in ("sent", "onpublish", "duration_s", "connect_s", "connack_missing", "publish_rc_errors", "linger_used_s")}))


def sub(a):
    raise_nofile()
    recv = []
    disc = []
    ready = threading.Event()
    c = mqtt.Client(client_id="pyb-sub-" + uuid.uuid4().hex[:12], clean_session=True)

    def on_connect(cl, ud, fl, rc):
        if rc == 0:
            cl.subscribe(a.topic, qos=a.qos)

    def on_subscribe(cl, ud, mid, granted):
        ready.set()

    def on_message(cl, ud, m):
        recv.append((time.time_ns(), m.payload, m.dup))

    c.on_connect, c.on_subscribe, c.on_message = on_connect, on_subscribe, on_message
    c.on_disconnect = lambda cl, ud, rc: disc.append((time.time_ns(), rc))
    c.connect(a.host, a.port, keepalive=60)
    c.loop_start()
    if not ready.wait(30):
        print("subscriber: no SUBACK", file=sys.stderr)
        sys.exit(2)
    t_ready = time.time_ns()
    open(a.ready, "w").write(str(t_ready))
    t_start = time.time()
    while not os.path.exists(a.stop) and time.time() - t_start < a.max_wait:
        if a.progress:
            with open(a.progress + ".tmp", "w") as f:
                f.write(str(len(recv)))
            os.replace(a.progress + ".tmp", a.progress)
        time.sleep(0.25)
    c.disconnect()
    c.loop_stop()
    os.makedirs(a.out, exist_ok=True)
    seen, dups, bad = set(), 0, 0
    with gzip.open(os.path.join(a.out, "recv.csv.gz"), "wt") as f:
        f.write("t_recv_ns,t_send_ns,idx,seq,dup_flag\n")
        for tr, pl, dupf in recv:
            if len(pl) < 16:
                bad += 1
                continue
            ts, i, s = struct.unpack(FMT, pl[:16])
            if (i, s) in seen:
                dups += 1
            seen.add((i, s))
            f.write(f"{tr},{ts},{i},{s},{int(dupf)}\n")
    summ = {"role": "sub", "host": platform.node(), "qos": a.qos, "topic": a.topic, "received": len(recv),
            "unique": len(seen), "duplicates": dups, "malformed": bad, "disconnects": disc,
            "python": platform.python_version(), "paho": paho.mqtt.__version__, "t_ready_ns": t_ready,
            "select_shim": "poll" if mqtt.select is _PollSelect else "none",
            "cpu_user_s": resource.getrusage(resource.RUSAGE_SELF).ru_utime, "cpu_sys_s": resource.getrusage(resource.RUSAGE_SELF).ru_stime}
    json.dump(summ, open(os.path.join(a.out, "sub_summary.json"), "w"), indent=1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("role", choices=["pub", "sub"])
    ap.add_argument("--host", required=True)
    ap.add_argument("--port", type=int, default=1883)
    ap.add_argument("--qos", type=int, required=True)
    ap.add_argument("--topic", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--n", type=int, default=1001)
    ap.add_argument("--budget", type=float, default=1.0)
    ap.add_argument("--linger", type=float, default=15.0)
    ap.add_argument("--ready", default="")
    ap.add_argument("--stop", default="")
    ap.add_argument("--max-wait", type=float, default=300.0)
    ap.add_argument("--progress", default="")
    ap.add_argument("--connack-timeout", type=float, default=30.0)
    a = ap.parse_args()
    pub(a) if a.role == "pub" else sub(a)


if __name__ == "__main__":
    main()
