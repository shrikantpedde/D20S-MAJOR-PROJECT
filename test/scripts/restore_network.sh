#!/bin/bash
set -e
NODE=$1
docker exec "d2os-${NODE}" tc qdisc del dev eth0 root 2>/dev/null || true
docker exec "d2os-${NODE}" iptables -F OUTPUT 2>/dev/null || true
echo "Restored network on d2os-${NODE}"
