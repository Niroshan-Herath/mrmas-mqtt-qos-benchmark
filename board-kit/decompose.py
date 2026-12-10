#!/usr/bin/env python3
"""Latency decomposition from packet captures (Python 3 standard library only).

usage: decompose.py RUN_DIR BROKER_IP [MQTT_PORT [BROKER_SIDE_PORT]]

(With a TCP proxy between clients and broker, e.g. a channel emulator, the
client-side and broker-side connections use different ports; give both.)

RUN_DIR holds client.pcap (client host), broker.pcap (broker host),
pub.csv.gz and recv.csv.gz written by mqbench. Each PUBLISH is matched across
the captures by the (publisher, sequence number) in its payload header, and
its latency L = recv - app is split into

  Q = departure from client host - application timestamp   (client clock)
  B = departure from broker host - arrival at broker host  (broker clock)
  N = arrival at client host - departure from client host - B   (client clock;
      both directions of network transit)
  R = application receive - arrival at client host          (client clock)

so that L = Q + B + N + R, and every term is a difference of readings of one
clock. A PUBLISH's time is that of the TCP segment carrying its last byte.
Writes decomp.csv.gz (per message) and decomp.json (summary).
"""
import csv, gzip, io, json, os, statistics, struct, sys

MAGIC = 0xB7


def pcap_packets(path):
    with open(path, "rb") as f:
        gh = f.read(24)
        magic = struct.unpack("<I", gh[:4])[0]
        if magic in (0xA1B2C3D4, 0xA1B23C4D):
            endian = "<"
        else:
            endian = ">"
            magic = struct.unpack(">I", gh[:4])[0]
        nano = magic == 0xA1B23C4D
        linktype = struct.unpack(endian + "I", gh[20:24])[0]
        hdr = struct.Struct(endian + "IIII")
        while True:
            ph = f.read(16)
            if len(ph) < 16:
                return
            sec, frac, incl, _ = hdr.unpack(ph)
            data = f.read(incl)
            ts = sec * 1_000_000_000 + (frac if nano else frac * 1000)
            yield ts, linktype, data


def ip_tcp(linktype, d):
    if linktype == 1:  # Ethernet
        et, off = struct.unpack("!H", d[12:14])[0], 14
        while et == 0x8100:
            et, off = struct.unpack("!H", d[off + 2:off + 4])[0], off + 4
    elif linktype == 113:  # Linux cooked v1
        et, off = struct.unpack("!H", d[14:16])[0], 16
    elif linktype == 276:  # Linux cooked v2
        et, off = struct.unpack("!H", d[0:2])[0], 20
    elif linktype in (12, 101):  # raw IP
        et, off = 0x0800, 0
    else:
        return None
    if et != 0x0800 or len(d) < off + 20:
        return None
    ihl = (d[off] & 0x0F) * 4
    if d[off + 9] != 6:
        return None
    tot = struct.unpack("!H", d[off + 2:off + 4])[0]
    src, dst = d[off + 12:off + 16], d[off + 16:off + 20]
    t = off + ihl
    sport, dport, seq = struct.unpack("!HHI", d[t:t + 8])
    doff = (d[t + 12] >> 4) * 4
    flags = d[t + 13]
    payload = d[t + doff: off + tot]
    return ".".join(map(str, src)), sport, ".".join(map(str, dst)), dport, seq, flags, payload


class Stream:
    """In-order TCP byte stream with an incremental MQTT parser."""

    def __init__(self):
        self.next = None
        self.buf = bytearray()
        self.ooo = {}
        self.gaps = 0

    def feed(self, seq, flags, payload, ts, out):
        if flags & 0x02:  # SYN
            self.next = (seq + 1) & 0xFFFFFFFF
            return
        if not payload:
            return
        if self.next is None:
            self.next = seq
        diff = (seq - self.next) & 0xFFFFFFFF
        if diff >= 0x80000000:  # retransmission / overlap
            behind = (self.next - seq) & 0xFFFFFFFF
            if behind >= len(payload):
                return
            payload, seq = payload[behind:], self.next
            diff = 0
        if diff > 0:
            self.ooo[seq] = (payload, ts)
            if len(self.ooo) > 2000:  # capture lost a segment: skip the gap
                s = min(self.ooo, key=lambda x: (x - self.next) & 0xFFFFFFFF)
                self.gaps += 1
                self.buf.clear()
                self.next = s
                self._resync = True
                p, t = self.ooo.pop(s)
                self._append(p, t, out)
                self._drain(out)
            return
        self._append(payload, ts, out)
        self._drain(out)

    def _drain(self, out):
        while self.next in self.ooo:
            p, t = self.ooo.pop(self.next)
            self._append(p, t, out)

    def _append(self, payload, ts, out):
        self.buf += payload
        self.next = (self.next + len(payload)) & 0xFFFFFFFF
        if getattr(self, "_resync", False):
            i = self.buf.find(b"bench/")
            if i < 4:
                return
            # back up to the fixed header that precedes this topic
            for k in range(i - 3, max(-1, i - 8), -1):
                if self.buf[k] >> 4 == 3:
                    del self.buf[:k]
                    self._resync = False
                    break
            else:
                return
        b = self.buf
        pos = 0
        n = len(b)
        while pos + 2 <= n:
            h = b[pos]
            mult, rl, i = 1, 0, pos + 1
            ok = False
            while i < n and i < pos + 5:
                c = b[i]
                rl += (c & 0x7F) * mult
                mult *= 128
                i += 1
                if not c & 0x80:
                    ok = True
                    break
            if not ok or i + rl > n:
                break
            if h >> 4 == 3:
                body = b[i:i + rl]
                tl = struct.unpack("!H", body[:2])[0]
                off = 2 + tl + (2 if (h >> 1) & 3 else 0)
                p = body[off:off + 17]
                if len(p) == 17 and p[0] == MAGIC:
                    pub, seq = struct.unpack("!II", p[1:9])
                    out.append((pub, seq, ts, bool(h & 0x08)))
            pos = i + rl
        if pos:
            del self.buf[:pos]


def publishes(path, broker_ip, port=1883):
    """Return {'to': {(pub,seq): ts}, 'from': {...}} for PUBLISH packets
    towards and from the broker's MQTT port (first occurrence)."""
    streams, res, cnt = {}, {"to": {}, "from": {}}, {"to": 0, "from": 0, "dup": 0}
    for ts, lt, d in pcap_packets(path):
        r = ip_tcp(lt, d)
        if not r:
            continue
        src, sport, dst, dport, seq, flags, payload = r
        if dport == port:
            direction = "to"
        elif sport == port:
            direction = "from"
        else:
            continue
        key = (src, sport, dst, dport)
        st = streams.get(key)
        if st is None:
            st = streams[key] = Stream()
        out = []
        st.feed(seq, flags, payload, ts, out)
        m = res[direction]
        for pub, s, t, dup in out:
            cnt[direction] += 1
            if (pub, s) in m:
                cnt["dup"] += 1
                continue
            m[(pub, s)] = t
    gaps = sum(s.gaps for s in streams.values())
    return res, cnt, gaps


def read_csv_gz(path):
    with gzip.open(path, "rt") as f:
        return list(csv.DictReader(f))


def stats(v):
    if not v:
        return {"n": 0}
    v = sorted(v)
    q = lambda p: v[min(len(v) - 1, int(round(p / 100 * (len(v) - 1))))]
    return {"n": len(v), "mean": statistics.fmean(v), "p50": q(50), "p95": q(95), "p99": q(99),
            "min": v[0], "max": v[-1]}


def main():
    d, broker_ip = sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else ""
    port = int(sys.argv[3]) if len(sys.argv) > 3 else 1883
    bport = int(sys.argv[4]) if len(sys.argv) > 4 else port
    cli, ccnt, cg = publishes(os.path.join(d, "client.pcap"), broker_ip, port)
    brk, bcnt, bg = publishes(os.path.join(d, "broker.pcap"), broker_ip, bport)
    pubs = {(int(r["pub"]), int(r["seq"])): int(r["app_ns"]) for r in read_csv_gz(os.path.join(d, "pub.csv.gz"))}
    recv = {}
    for r in read_csv_gz(os.path.join(d, "recv.csv.gz")):
        k = (int(r["pub"]), int(r["seq"]))
        if k not in recv:
            recv[k] = int(r["recv_ns"])
    rows, comp = [], {k: [] for k in "QBNRL"}
    for k, app in pubs.items():
        dc, ac = cli["to"].get(k), cli["from"].get(k)
        ab, db = brk["to"].get(k), brk["from"].get(k)
        rv = recv.get(k)
        if None in (dc, ac, ab, db, rv):
            continue
        Q, B, C, R = dc - app, db - ab, ac - dc, rv - ac
        N = C - B
        L = rv - app
        rows.append((k[0], k[1], app, dc, ab, db, ac, rv, Q, B, N, R, L))
        for name, val in zip("QBNRL", (Q, B, N, R, L)):
            comp[name].append(val / 1e6)
    with gzip.open(os.path.join(d, "decomp.csv.gz"), "wt") as f:
        w = csv.writer(f)
        w.writerow(["pub", "seq", "app_ns", "dep_client_ns", "arr_broker_ns", "dep_broker_ns", "arr_client_ns", "recv_ns",
                    "Q_ns", "B_ns", "N_ns", "R_ns", "L_ns"])
        w.writerows(rows)
    summ = {"published": len(pubs), "received": len(recv), "matched": len(rows),
            "client_capture": ccnt, "broker_capture": bcnt, "capture_gaps": {"client": cg, "broker": bg},
            "ms": {k: stats(v) for k, v in comp.items()}}
    json.dump(summ, open(os.path.join(d, "decomp.json"), "w"), indent=1)
    m = summ["ms"]
    print(f"matched {len(rows)}/{len(pubs)}; median Q {m['Q'].get('p50', 0):.3f} B {m['B'].get('p50', 0):.3f} "
          f"N {m['N'].get('p50', 0):.3f} R {m['R'].get('p50', 0):.3f} ms")


if __name__ == "__main__":
    main()
