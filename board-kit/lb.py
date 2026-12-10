#!/usr/bin/env python3
"""Single MQTT endpoint for the two-board EMQX cluster (failover_board phase).

Each new client connection is assigned round-robin to the next reachable node, as the
Docker Swarm ingress routing mesh of the original two-board cluster did: if the chosen
node refuses the connection (it has been stopped), the next node is tried.
Usage: lb.py LISTEN_PORT FIRST_INDEX LOGFILE HOST:PORT [HOST:PORT ...]
FIRST_INDEX picks the node for the first connection (mqbench connects its subscriber first).
"""
import asyncio, resource, sys, time

_soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
resource.setrlimit(resource.RLIMIT_NOFILE, (_hard, _hard))   # two sockets per client connection

port, first, logf = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
ups = [(h, int(p)) for h, p in (a.rsplit(":", 1) for a in sys.argv[4:])]
state = {"n": first}
log = open(logf, "a", buffering=1)

async def pipe(r, w):
    try:
        while True:
            d = await r.read(65536)
            if not d:
                break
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
    log.write(f"{time.time_ns()} conn {k0} {h}\n")
    await asyncio.gather(pipe(cr, uw), pipe(ur, cw))

async def main():
    srv = await asyncio.start_server(handle, "0.0.0.0", port, backlog=4096)
    log.write(f"{time.time_ns()} listening {port} first {first} ups {ups}\n")
    async with srv:
        await srv.serve_forever()

asyncio.run(main())
