#!/bin/bash
set -e
NODE=$1
DELAY_MS=$2
docker exec "d2os-${NODE}" tc qdisc add dev eth0 root netem delay "${DELAY_MS}ms"
echo "Injected ${DELAY_MS}ms delay on d2os-${NODE}"
