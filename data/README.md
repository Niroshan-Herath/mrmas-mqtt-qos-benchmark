# Per-message records (Zenodo)

The per-message records are too large for GitHub (about 1.0 GB) and are
archived on Zenodo: **https://doi.org/10.5281/zenodo.25034761**

| Archive | Size | SHA-256 |
|---|---|---|
| `emulated-per-message.zip` | 373 MB | `4a701134d0292928a797c4545ffe9707d58838f20fed15cdb4813906864ce238` |
| `board-main-per-message.zip` | 230 MB | `1134fc299c9de11988531501f61ba8ad577b71a61fd310792b4895e2e50d8f65` |
| `board-extended-per-message.zip` | 255 MB | `28a8fff00db6a26e6fc36c84e7a92ced00e09759c48a4f7b68c7b9e27d351ecb` |
| `board-failover-pilot.zip` | 20 MB | `afb9e8d8d48138de40a0365eb0b2ebb2b8edfe76f3571fb2fb1e1c424ec6dd4a` |
| `board-diag-per-message.zip` | 31 MB | `6b5d578cb7d10e74e40e61997a1c4ca072101fe0962ab58750b509b521e1473e` |
| `emulated-capped-per-message.zip` | 61 MB | `b759d9a74fa5f5a2aabfea5855a3815ddea10642ffa8230660bf4d192ebb01d2` |

* `emulated-per-message.zip`: `recv.csv.gz` and `pub.csv.gz` of every run on the
  emulated node, and `decomp.csv.gz` of the decomposition runs
  (`results/emulated/...`).
* `board-main-per-message.zip`: the board campaign of 9 Dec 2026 (rate sweep,
  burst cells, co-location, broker comparison, window test; `results/board/...`).
* `board-extended-per-message.zip`: the 20-minute runs, the second-station runs,
  the PeraSwarm co-location runs and the two-board failover
  (`results/board/...`, `results/board-failover/...`).
* `board-failover-pilot.zip`: the complete first two-board failover attempt,
  not used in the paper (`results/board-failover-pilot/...`).
* `board-diag-per-message.zip`: the follow-up board runs of 18 Dec 2026
  (`results/board-diag/...`): the re-implemented Python burst of the
  preliminary measurements, the mqbench burst generated on a PC, and the
  two-board failover diagnostics and the trials with the containers'
  open-file limit raised.
* `emulated-capped-per-message.zip`: the rate sweep, burst and paced burst on
  the emulated node with the broker's vCPU capped to the board's CoreMark score
  (`results/emulated-capped/...`).

Download the archives into the repository root and unzip them there; each
file lands next to the `summary.json` of its run:

```bash
for f in emulated-per-message.zip board-main-per-message.zip board-extended-per-message.zip \
         board-diag-per-message.zip emulated-capped-per-message.zip; do unzip -n "$f"; done
```

File formats (one row per message, nanosecond timestamps from one clock):

* `pub.csv.gz`: `pub, seq, app_ns` (scheduled send time, also in the payload),
  `call_ns` (publish call), `write_ns` (socket write), `ack_ns` (PUBACK/PUBCOMP,
  QoS 1/2), `resent`.
* `recv.csv.gz`: `sub, pub, seq, send_ns, recv_ns, qos, mqtt_dup`.
* In `results/board-diag/pyburst/` (written by `board-kit/pyburst.py`, not
  mqbench): `pub.csv.gz` has `idx, seq, mid, t_call_ns, rc, t_onpub_ns` (publish
  call, paho return code, and the time paho reported the message written (QoS 0)
  or acknowledged (QoS 1/2)); `recv.csv.gz` has `t_recv_ns, t_send_ns, idx, seq,
  dup_flag`. Publisher and subscriber ran on different hosts in
  `z2wpub_pcsub`, so their timestamps there come from two clocks.
* `decomp.csv.gz`: per message, `pub, seq, app_ns`, the capture times of the
  PUBLISH leaving the client, reaching and leaving the broker and reaching the
  subscriber's connection (`dep_client_ns, arr_broker_ns, dep_broker_ns,
  arr_client_ns`), `recv_ns`, and the latency components `Q_ns, B_ns, N_ns, R_ns,
  L_ns` (Section III-H of the paper).
