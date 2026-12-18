# Board kit

The scripts that ran the physical-board experiments of the paper (Section III-B
and IV-I). `run.py` runs on the **client board** and drives the broker board
over SSH; every phase is resumable (`state.json`) and writes one folder per run.

## Hosts used in the paper

| Host | Role |
|---|---|
| Orange Pi Zero 3 (H618, 4x Cortex-A53, 4 GB, Ubuntu 22.04) | broker: EMQX 5.8.0, Mosquitto 2.0.22 and NanoMQ 0.24.11 in Docker; 1-s resource sampler `remote/sampler.py` |
| Orange Pi Zero 2W (same SoC and memory, Ubuntu 24.04) | client: runs `run.py` and `mqbench` (all publishers and the subscriber) |
| PC on the same network (Linux under WSL) | second Wi-Fi station (`bg_udp.py send`) and, for the two-board failover, the clients and `lb.py` |

All on one 2.4 GHz 802.11n access point.

## Setup

1. Build the load generator for the boards (and for a PC):

       cd ../mqbench
       CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags "-s -w" -o ../board-kit/bin/mqbench-arm64 .
       CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o ../board-kit/bin/mqbench-amd64 .

2. Copy `board-kit/` to the client board, `cp config.env.example config.env`
   and set `BROKER_SSH` (user@address of the broker board) and the Wi-Fi
   interface names. The client needs password-less SSH to the broker, and the
   broker's user must be in the `docker` group. `setup.sh` does this for the
   hosts of the original plan; on the boards of the paper the same steps were
   done by hand.
3. `python3 run.py check` pulls the EMQX image, copies the sampler and runs a
   short smoke test. `python3 run.py plan` lists the phases and their duration.

## Phases used in the paper

    python3 run.py cpubench burst rate coloc_synth burst_raised baseline paced_burst   # cpubench: superseded by coremark
    python3 run.py loopback rate_window burst_raisedfs brokers_board
    python3 run.py endurance
    BG_LABEL=bg0 python3 run.py wifi_bg_ext     # also bg8, bg16 (see below)
    python3 run.py pera_record pera_trace coloc_pera
    python3 run.py package                     # zips ~/mqbench-results

* **Second Wi-Fi station** (`wifi_bg_ext`): before a labelled level, start
  `python3 bg_udp.py sink 5299 sink.csv` on the client board and
  `python3 bg_udp.py send <client address> 5299 <Mbit/s> 86400` on the third
  host; the phase itself only runs the cells.
* **PeraSwarm** (`pera_record`, `pera_trace`, `coloc_pera`): needs PeraSwarm's
  `swarm-simulator` and `robot-library` images and their configuration on the
  broker board (`PERA_DIR`, default `/pera-draft`); they are started with plain
  Docker and reach the measured broker under the name `emqx`.
* **Two-board failover** (`failover_board`): run on the PC with a
  `config.env` that sets `BROKER_SSH`, `NODE2_SSH` (the second board),
  `CLIENT_WIFI_IFACE`, `SSH_KEY` and `SSH_CONTROL=1`. Each trial starts a new
  two-node cluster (one EMQX node per board, host networking, static seeds),
  starts `lb.py` (one endpoint that gives each new connection to the next
  reachable node), and stops one node with `docker stop` 10 s into the run.

## Follow-up runs (18 Dec 2026)

Results in `../results/board-diag/`; analysis in `../analysis/board_diag.py`.

    # on the PC (config.env with BROKER_SSH, NODE2_SSH, SSH_KEY, SSH_CONTROL=1):
    python3 run.py coremark              # CoreMark, 1 and 4 threads, on both boards and the PC
    python3 run.py limits                # Docker/containerd versions and the EMQX container's open-file limit
    python3 run.py failover_diag         # 16 Zero 3/Zero 2W stops with EMQX logs at level info (lb_diag.py)
    python3 run.py failover_fix          # 15 Zero 3 stops with --ulimit nofile=1048576 on both nodes
    PYB_ARM=pc python3 run.py pyburst    # the preliminary Python burst, generated on the PC
    python3 run.py pyburst_split         # the same, publishers on the Zero 2W, subscriber on the PC
    python3 run.py burst_pc              # the mqbench burst, generated on the PC
    # on the client board:
    PYB_ARM=z2w python3 run.py pyburst   # the preliminary Python burst, generated on the Zero 2W

* `pyburst.py` re-implements the Python generator of the preliminary
  measurements: 1001 paho-mqtt 1.6.1 clients in one process, each with its own
  network thread, released by one barrier and publishing as fast as they can
  for 1 s (19-byte payload carrying the send time, publisher index and
  sequence number). paho-mqtt 1.6.1 waits on its sockets with `select()`,
  which cannot watch file descriptors above 1023, and 1001 threaded clients
  hold about 3000; the script therefore answers that one call with `poll()`
  (`PYB_NO_POLL=1` restores `select()`, with which only about 340 clients
  connect). Install it with `pip install paho-mqtt==1.6.1`.
* `lb_diag.py` is `lb.py` with a log line for every closed connection
  (duration and bytes in each direction), so that a connection the broker
  never answered (no CONNACK) can be told apart from one it closed.
* mqbench 1.0.2 adds a `connect_err:<reason>` event for every failed
  reconnection attempt.
* CoreMark (EEMBC, `github.com/eembc/coremark`, POSIX port) was built with GCC
  13.3, `-O2 -DPERFORMANCE_RUN=1 -DITERATIONS=0` (and `-DMULTITHREAD=4
  -DUSE_PTHREAD` for four threads), statically for arm64; `run.py coremark`
  expects the binaries as `coremark/coremark-<arm64|x86_64>-<t1|t4>`.

Other phases in `run.py` (e.g. `overhead`, `network`, `coloc` with trace
replay, `failover` through Docker Swarm, `etsi_load`) were written for the
original testbed plan and were not used in the paper. `analyze.py` is an
earlier stand-alone analysis; the paper's numbers come from `../analysis/`.
