#!/bin/bash
set -e
NODE=$1
LOSS_PCT=$2
docker exec "d2os-${NODE}" tc qdisc add dev eth0 root netem loss "${LOSS_PCT}%"
echo "Injected ${LOSS_PCT}% packet loss on d2os-${NODE}"
