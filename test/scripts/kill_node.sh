#!/bin/bash
set -e
NODE=$1
docker stop "d2os-${NODE}"
echo "Killed d2os-${NODE}"
