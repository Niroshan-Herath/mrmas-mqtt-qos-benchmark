#!/usr/bin/env python3
"""Single MQTT endpoint for the two-board EMQX cluster, with per-connection accounting.

As lb.py: each new client connection is assigned round-robin to the next reachable node; if the
chosen node refuses the connection (it has been stopped), the next node is tried. In addition,
every connection's end is logged with its duration and the bytes carried in each direction, so
that a connection on which the broker never answered (no CONNACK: 0 bytes towards the client)
can be told apart from one that the broker closed.
Usage: lb_diag.py LISTEN_PORT FIRST_INDEX LOGFILE HOST:PORT [HOST:PORT ...]
Log lines: <ns> listening ... | <ns> refused <host> | <ns> conn <k> <host> | <ns> close <k> <host> <ms> <up> <down>
"""
import asyncio, resource, sys, time

_soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
resource.setrlimit(resource.RLIMIT_NOFILE, (_hard, _hard))

port, first, logf = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
ups = [(h, int(p)) for h, p in (a.rsplit(":", 1) for a in sys.argv[4:])]
state = {"n": first}
log = open(logf, "a", buffering=1)


async def pipe(r, w, cnt, i):
    try:
        while True:
            d = await r.read(65536)
            if not d:
                break
            cnt[i] += len(d)
            w.write(d)
            await w.drain()
    except Exception:
        pass
    finally:
        try:
            w.close()
        except Exception:
            pass


async def handle(cr, cw):
    k0 = state["n"]
    state["n"] += 1
    for k in range(len(ups)):
        h, p = ups[(k0 + k) % len(ups)]
        try:
            ur, uw = await asyncio.wait_for(asyncio.open_connection(h, p), 2.0)
            break
        except Exception:
            log.write(f"{time.time_ns()} refused {h}\n")
    else:
        cw.close()
        return
    t0 = time.time_ns()
    log.write(f"{t0} conn {k0} {h}\n")
    cnt = [0, 0]                       # client->broker, broker->client
    await asyncio.gather(pipe(cr, uw, cnt, 0), pipe(ur, cw, cnt, 1))
    t1 = time.time_ns()
    log.write(f"{t1} close {k0} {h} {(t1 - t0) / 1e6:.0f} {cnt[0]} {cnt[1]}\n")


async def main():
    srv = await asyncio.start_server(handle, "0.0.0.0", port, backlog=4096)
    log.write(f"{time.time_ns()} listening {port} first {first} ups {ups}\n")
    async with srv:
        await srv.serve_forever()

asyncio.run(main())
