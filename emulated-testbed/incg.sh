#!/bin/bash
# run a command inside the "clients" cgroups (CPU 0)
for c in /sys/fs/cgroup/cpuset/clients /sys/fs/cgroup/cpuacct/clients; do echo $$ > $c/cgroup.procs; done
exec "$@"
