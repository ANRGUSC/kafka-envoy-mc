#!/usr/bin/env bash
set -euo pipefail
unset PYTHONOPTIMIZE
cd "$(dirname "$0")"
source ./runtime.sh
export KAFKA_LIBS="$k/libs/*"
export KAFKA_HEAP_OPTS="-Xms128M -Xmx320M -XX:ActiveProcessorCount=2"
out=$(mktemp -d "$PWD/evidence/failover.XXXXXXXX")
echo "$kv $ev" > "$out/versions"
echo "Logs: $out"
python3 failover.py "$k" "$envoy" "$out" | tee "$out/run.txt"
bash replay.sh "$out"
