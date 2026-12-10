#!/usr/bin/env python3
"""Background Wi-Fi traffic for the wifi_bg_ext phase (stdlib only).

send HOST PORT MBITS SECONDS  - Poisson stream of 1472-byte UDP payloads (1500-byte IP packets)
                                at MBITS Mbit/s of IP traffic, as the emulated background station
sink PORT LOGFILE              - counts what arrives; every 10 s logs time, Mbit/s received
                                and the share of packets missing from the sequence
"""
import random, socket, struct, sys, time

def send(host, port, mbits, seconds):
    size = 1472
    rate = mbits * 1e6 / (1500 * 8)            # packets per second (IP packets of 1500 bytes)
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1 << 20)
    pad = bytes(size - 12)
    t0 = time.perf_counter(); nxt = t0; seq = 0; errs = 0
    rnd = random.Random(1)
    while time.perf_counter() - t0 < seconds:
        now = time.perf_counter()
        if now < nxt:
            time.sleep(min(nxt - now, 0.002))
            continue
        while nxt <= now:
            try:
                s.sendto(struct.pack("!Qf", seq, 0.0) + pad, (host, port))
            except OSError:
                errs += 1
            seq += 1
            nxt += rnd.expovariate(rate)
    print(f"sent {seq} packets, {errs} send errors, {seq * 1500 * 8 / 1e6 / (time.perf_counter() - t0):.2f} Mbit/s")

def sink(port, logfile):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 << 20)
    s.bind(("0.0.0.0", port))
    s.settimeout(1.0)
    f = open(logfile, "a", buffering=1)
    f.write("time_s,mbit_s,packets,missing_share\n")
    t_last = time.time(); n = 0; lo = hi = None
    while True:
        try:
            d, _ = s.recvfrom(2048)
            seq = struct.unpack("!Q", d[:8])[0]
            n += 1
            lo = seq if lo is None else min(lo, seq)
            hi = seq if hi is None else max(hi, seq)
        except socket.timeout:
            pass
        now = time.time()
        if now - t_last >= 10:
            exp = (hi - lo + 1) if hi is not None else 0
            miss = 1 - n / exp if exp else 0
            f.write(f"{now:.1f},{n * 1500 * 8 / 1e6 / (now - t_last):.2f},{n},{miss:.4f}\n")
            t_last = now; n = 0; lo = hi = None

if __name__ == "__main__":
    if sys.argv[1] == "send":
        send(sys.argv[2], int(sys.argv[3]), float(sys.argv[4]), float(sys.argv[5]))
    else:
        sink(int(sys.argv[2]), sys.argv[3])
