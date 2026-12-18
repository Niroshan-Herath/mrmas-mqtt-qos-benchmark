# Emulated edge testbed

* `labrun.py`: runs every phase of the emulated campaign
  (`python3 labrun.py <phase> ...`); results go to `../results/emulated` unless
  `RES` is set.
* `broker.sh`: starts EMQX 5.8.0, Mosquitto 2.0.18, NanoMQ 0.24.11 or the
  two-node EMQX cluster inside the broker's control group (`edge`: one vCPU,
  4 GB).
* `incg.sh`: runs a command in the clients' control group.
* `caprun.py`: repeats the rate sweep, the burst and the paced burst with the
  broker's vCPU limited by a CFS quota (`cpu.cfs_quota_us` of the `edge`
  group in the `cpu` hierarchy) to the Orange Pi Zero 3's CoreMark score
  (60 ms per 100 ms); results in `../results/emulated-capped`.
* `decompose.py`: matches packet captures to per-message records and splits
  each latency into publisher queueing, broker residence and channel transit.

The channel emulator is `../wlanemu` and the load generator `../mqbench`.
