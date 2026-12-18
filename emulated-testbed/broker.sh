#!/bin/bash
# Start/stop the broker under test inside the "edge" cgroups (CPU 1 only, 4 GB; optional CPU quota).
# usage: broker.sh start emqx|mosquitto|nanomq [default|raised] ; broker.sh stop
CG="/sys/fs/cgroup/memory/edge /sys/fs/cgroup/cpuset/edge /sys/fs/cgroup/cpuacct/edge /sys/fs/cgroup/cpu/edge"   # cpu/edge: optional CFS quota (cap.sh)
stop() {
  pkill -9 -f "/opt/emqx1/" 2>/dev/null; pkill -9 -f "/opt/emqx2/" 2>/dev/null; pkill -9 -x mosquitto 2>/dev/null; pkill -9 -f "nanomq start" 2>/dev/null
  pkill -9 -f "epmd" 2>/dev/null
  sleep 1
}
start() {
  kind=$1; lim=${2:-default}
  if [ "$lim" = raised ]; then INF=128; MQ=200000; else INF=32; MQ=1000; fi
  case $kind in
    emqx)
      rm -rf /opt/emqx1/data/mnesia /opt/emqx1/data/configs /opt/emqx1/log/*
      echo "mqbench:mqbench-secret" > /opt/emqx1/etc/mqb_api_key.conf
      CMD="env EMQX_NODE__NAME=emqx1@127.0.0.1 EMQX_NODE__COOKIE=mqbench EMQX_MQTT__MAX_INFLIGHT=$INF EMQX_MQTT__MAX_MQUEUE_LEN=$MQ EMQX_MQTT__MQUEUE_STORE_QOS0=true EMQX_API_KEY__BOOTSTRAP_FILE=/opt/emqx1/etc/mqb_api_key.conf EMQX_LOG__CONSOLE__LEVEL=warning EMQX_LOG__FILE__DEFAULT__LEVEL=warning /opt/emqx1/bin/emqx foreground";;
    mosquitto)
      printf 'listener 1883 127.0.0.1\nallow_anonymous true\npersistence false\nlog_dest none\n' > /tmp/mosq.conf
      CMD="mosquitto -c /tmp/mosq.conf";;
    nanomq)
      CMD="/opt/nanomq/usr/local/bin/nanomq start --url nmq-tcp://127.0.0.1:1883";;
  esac
  nohup sh -c "for c in $CG; do echo \$\$ > \$c/cgroup.procs; done; exec $CMD" > /tmp/broker_$kind.log 2>&1 &
  for i in $(seq 1 120); do
    if [ $kind = emqx ]; then curl -s http://127.0.0.1:18083/status 2>/dev/null | grep -q "is running" && break
    else (echo > /dev/tcp/127.0.0.1/1883) 2>/dev/null && break; fi
    sleep 1
  done
  sleep 2
}
# two-node EMQX cluster (static seeds) for the failover experiments; node N
# listens on MQTT 188(2+N), dashboard 1808(2+N)
node() {
  n=$1; d=/opt/emqx$n; off=$((n-1))
  rm -rf $d/data/mnesia $d/data/configs $d/log/*
  echo "mqbench:mqbench-secret" > $d/etc/mqb_api_key.conf
  cat > $d/node.env <<EOV
export EMQX_NODE__NAME=emqx$n@127.0.0.1
export EMQX_NODE__COOKIE=mqbench
export EMQX_CLUSTER__DISCOVERY_STRATEGY=static
export EMQX_CLUSTER__STATIC__SEEDS='["emqx1@127.0.0.1","emqx2@127.0.0.1"]'
export EMQX_LISTENERS__TCP__DEFAULT__BIND=0.0.0.0:$((1883+off))
export EMQX_LISTENERS__SSL__DEFAULT__BIND=0.0.0.0:$((8883+off*10))
export EMQX_LISTENERS__WS__DEFAULT__BIND=0.0.0.0:$((8083+off*10))
export EMQX_LISTENERS__WSS__DEFAULT__BIND=0.0.0.0:$((8084+off*10))
export EMQX_DASHBOARD__LISTENERS__HTTP__BIND=$((18083+off))
export EMQX_API_KEY__BOOTSTRAP_FILE=$d/etc/mqb_api_key.conf
export EMQX_LOG__CONSOLE__LEVEL=warning
EOV
  nohup sh -c "for c in $CG; do echo \$\$ > \$c/cgroup.procs; done; . $d/node.env; exec $d/bin/emqx foreground" > /tmp/broker_node$n.log 2>&1 &
}
case $1 in
  start) stop; start $2 $3;;
  stop) stop;;
  cluster) stop; node 1; node 2
     for i in $(seq 1 120); do
       n=$(curl -s -u mqbench:mqbench-secret http://127.0.0.1:18083/api/v5/nodes 2>/dev/null | grep -o '"node_status":"running"' | wc -l)
       [ "$n" -ge 2 ] && break; sleep 1; done; sleep 2;;
  node) node $2;;
esac
