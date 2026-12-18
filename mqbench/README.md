# mqbench

MQTT 3.1.1 load generator (Go 1.24, standard library only), version 1.0.2.

    go build -o mqbench .
    ./mqbench run -config run.json      # one run; writes summary.json, recv.csv.gz, pub.csv.gz, events.csv
    ./mqbench record -broker host:1883 -filter 'v1/#' -seconds 300 -out trace.csv

The publish call never blocks; QoS 1/2 messages beyond a 20-message in-flight
window wait in a client-side queue, as in paho-mqtt. Version 1.0.1 differs from
1.0.0 only in writing statistics that are undefined for a run as empty values;
1.0.2 also writes a `connect_err:<reason>` event to `events.csv` for every
failed reconnection attempt (used in the board failover diagnostics).
