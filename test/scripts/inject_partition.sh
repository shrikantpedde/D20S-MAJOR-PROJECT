#!/bin/bash
set -e
NODE_A=$1
NODE_B=$2
docker exec "d2os-${NODE_A}" iptables -A OUTPUT -d "d2os-${NODE_B}" -j DROP
docker exec "d2os-${NODE_B}" iptables -A OUTPUT -d "d2os-${NODE_A}" -j DROP
echo "Partitioned d2os-${NODE_A} <-> d2os-${NODE_B}"
