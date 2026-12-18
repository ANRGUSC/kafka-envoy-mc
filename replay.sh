#!/usr/bin/env bash
set -euo pipefail
unset PYTHONOPTIMIZE
cd "$(dirname "$0")"
read -r kv ev < "$1/versions"
cache="${XDG_CACHE_HOME:-$HOME/.cache}/kafka-envoy-mc"
export KAFKA_LIBS="$cache/kafka_2.13-$kv/libs/*"
export PATH="$PWD/.front/engine/target/release:$PATH"
export PYTHONPATH="$PWD/.front/python"
checker=check_failover.py
if [[ $kv == 4.4.0 ]]; then checker=kip1242.py; fi
python3 "$checker" "$1" | tee "$1/check.txt"
