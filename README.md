# MQTT QoS benchmark for Mixed-Reality Multi-Agent Systems (MR-MAS)

Code and data for the paper

> N. Herath, I. Nawinne and R. G. Ragel, "Empirical Evaluation of EMQX MQTT QoS
> Performance Under Mixed-Reality Multi-Agent Burst Loads on a
> Resource-Constrained Edge Node", submitted to *IEEE Access* (under review).

The study measures an EMQX 5.8.0 broker under many-publisher MR-MAS traffic at
the three MQTT QoS levels: at matched publish rates, in sweeps over rate,
publisher count, payload and fan-out, and in a synchronised 1001-publisher
burst. It ran on two testbeds:

* **Emulated edge node**: a virtual machine (2 vCPUs of an Intel Xeon at
  2.3 GHz, 8 GB, Ubuntu 24.04) in which Linux control groups confine the broker
  to one vCPU and 4 GB, the clients run on the other vCPU, and every connection
  passes through an emulated IEEE 802.11 channel (`wlanemu`).
* **Physical boards**: an Orange Pi Zero 3 broker (EMQX in Docker) and an
  Orange Pi Zero 2W client on a residential 2.4 GHz Wi-Fi network, including
  20-minute runs, a second Wi-Fi station, the real PeraSwarm stack co-located
  with the broker, and failover of a two-board EMQX cluster.

Every number in the paper's tables and text can be recomputed from the files
here and the per-message records on Zenodo.

## Contents

| Folder | What |
|---|---|
| `mqbench/` | The load generator (Go 1.24, standard library only). All publishers and the subscriber run in one process, so every latency is the difference of two readings of one clock; it records every message (publisher, sequence number, application, socket-write, acknowledgement and receive timestamps). |
| `wlanemu/` | The emulator of an infrastructure-mode 802.11 channel (Go), used on the emulated node. |
| `emulated-testbed/` | Scripts that ran the emulated campaign: `labrun.py` (all phases), `broker.sh` (EMQX, Mosquitto, NanoMQ and the two-node cluster in the broker's control groups), `incg.sh`, `decompose.py` (latency decomposition from packet captures). |
| `board-kit/` | The kit that ran the board experiments (`run.py`), the single-endpoint TCP proxy for the two-board cluster (`lb.py`), the background-traffic generator (`bg_udp.py`) and the 1-s resource sampler. See `board-kit/README.md`. |
| `analysis/` | `make_tables.py` (emulated node), `make_tables_board.py` (board campaign), `board_extras.py` (20-minute runs, second station, PeraSwarm, two-board failover); their outputs in `tables/`; and the figures in `figures/`. |
| `results/` | Per-run records **without** the per-message files: `run.json` (configuration), `summary.json` (counts and latency statistics), `meta.json` (broker counters before and after, control-group counters, events, failover stop times), `events.csv` and the 1-s sampler logs (`_sampler/*.jsonl`). `results/emulated/`, `results/board/` and `results/board-failover/`. |
| `data/` | How to obtain and unpack the per-message records (Zenodo). |

## Data on Zenodo

The per-message records (`recv.csv.gz`, `pub.csv.gz`, and `decomp.csv.gz` for
the decomposition runs), about 0.9 GB, are archived on Zenodo:
**https://doi.org/10.5281/zenodo.25034761**. Unzip the archives in the repository root; they
fill `results/` with the same layout. See `data/README.md`.

## Reproducing the tables

```bash
pip install numpy pandas scipy
# after unzipping the Zenodo archives into the repository root:
python3 analysis/make_tables.py results/emulated analysis/tables/emulated
python3 analysis/make_tables_board.py results/board analysis/tables/board
python3 analysis/board_extras.py results analysis/tables/board_extras
```

Each takes seconds to a few minutes. The per-run tables (`lab_runs.csv`),
per-cell means with 95% CIs (`lab_cells.csv`, `lab_burst_cells.csv`), tests
(`lab_tests.csv`), saturation points, latency decomposition, failover and
resource tables are the sources of the paper's numbers.

## Run layout

`results/<testbed>/<phase>/<cell>/q<QoS>/r<run>/`, and
`.../failover/<mode>/q<QoS>/t<trial>/` for failover.

* Emulated phases: `baseline`, `burst`, `paced_burst`, `burst_raised`, `rate`,
  `pubs`, `pubs_large`, `payload_sweep`, `fanout`, `network/<condition>`,
  `decomp`, `coloc/<load>`, `brokers/<broker>`, `failover`.
* Board phases: `baseline`, `burst`, `paced_burst`, `burst_raised`,
  `burst_raisedfs` (connection limit also raised), `rate`, `rate_window`
  (in-flight window 128), `loopback` (load generator on the broker board),
  `coloc_synth/<load>`, `brokers/<broker>`, `cpubench`, `testbed` (host
  descriptions; MAC addresses and the network name redacted), `endurance`,
  `wifi_bg/bg<Mbit/s>` (second Wi-Fi station; `sink_calib.csv` is the separate
  measurement of the traffic that arrived), `coloc_pera/<none|peraswarm>`,
  `pera` (PeraSwarm recordings, resource samples and logs; the first recording,
  `peraswarm_trace.csv`, is empty because EMQX's default ACL denies a
  subscription to `#`, so the trace was re-recorded on `v1/#` as
  `peraswarm_trace_v1.csv`). `run.log` is the board kit's log and
  `errors.log` the one run that was repeated after a load-generator fix.
* `board-failover/failover/<paced|paced_sub>/q<QoS>/t<trial>/`: two-board
  cluster, clients on a PC through `lb.py`, a new cluster for every trial.
  A first attempt that restarted the stopped node instead of building a new
  cluster, at 1001 msg/s, is archived on Zenodo as `board-failover-pilot.zip`
  and is not used in the paper.

## Re-running the experiments

* Emulated node: build `wlanemu` and `mqbench` (`go build` in each folder),
  create the control groups `edge` (one CPU, 4 GB) and `clients`, install
  EMQX 5.8.0, Mosquitto 2.0.18 and NanoMQ 0.24.11 as in
  `emulated-testbed/broker.sh`, then `python3 emulated-testbed/labrun.py <phase> ...`.
* Boards: see `board-kit/README.md`.

## Licence

Code: MIT (`LICENSE`). Data and figures: CC BY 4.0 (`DATA_LICENSE.md`).

## Citation

See `CITATION.cff`; please cite the paper once it is published.
