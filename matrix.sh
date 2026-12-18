#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
for kafka in 3.8.1 3.9.1 4.4.0; do
    for envoy in 1.33.2 1.34.1; do
        bash live.sh "$kafka" "$envoy"
        bash failover.sh "$kafka" "$envoy"
    done
done
