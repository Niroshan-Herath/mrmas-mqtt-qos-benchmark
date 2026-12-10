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

    python3 run.py cpubench burst rate coloc_synth burst_raised baseline paced_burst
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

Other phases in `run.py` (e.g. `overhead`, `network`, `coloc` with trace
replay, `failover` through Docker Swarm, `etsi_load`) were written for the
original testbed plan and were not used in the paper. `analyze.py` is an
earlier stand-alone analysis; the paper's numbers come from `../analysis/`.
