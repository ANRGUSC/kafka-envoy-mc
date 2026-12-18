#!/usr/bin/env bash
set -euo pipefail
unset PYTHONOPTIMIZE
cd "$(dirname "$0")"
source ./runtime.sh
if [[ $kv == 4.4.0 ]]; then export DUPLICATE_SOURCE=kafka44/KafkaDecision.java; fi
work=$(mktemp -d)
out=$(mktemp -d "$PWD/evidence/run.XXXXXXXX")
echo "Run logs: $out"
cleanup() {
    for pid in ${relay:-} ${proxy:-} ${broker:-}; do
        kill "$pid" 2>/dev/null || true
    done
    wait || true
    rm -rf "$work"
}
trap cleanup EXIT
echo "$kv $ev" > "$out/versions"
KAFKA_LIBS="$k/libs/*" PREDICTIONS="$out/predictions.json" bash run.sh | tee "$out/check.txt"
python3 - <<'PY'
import socket
for port in (19092, 29092, 39092, 39093):
    with socket.socket() as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", port))
PY
cat > "$work/server.properties" <<CONF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:39093
controller.listener.names=CONTROLLER
listeners=PLAINTEXT://127.0.0.1:39092,CONTROLLER://127.0.0.1:39093
advertised.listeners=PLAINTEXT://127.0.0.1:19092
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$work/data
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
CONF
export KAFKA_HEAP_OPTS="-Xms256M -Xmx512M"
"$k/bin/kafka-storage.sh" format -t "$("$k/bin/kafka-storage.sh" random-uuid)" -c "$work/server.properties"
"$k/bin/kafka-server-start.sh" "$work/server.properties" >"$out/broker.log" 2>&1 &
broker=$!
"$envoy" --disable-hot-restart --concurrency 1 -c "$PWD/envoy.yaml" >"$out/envoy.log" 2>&1 &
proxy=$!
for i in {1..120}; do
    kill -0 "$broker"
    kill -0 "$proxy"
    if grep -q 'Kafka Server started' "$out/broker.log"; then break; fi
    sleep .5
done
grep -q 'Kafka Server started' "$out/broker.log" || { tail "$out/broker.log"; exit 1; }
for mode in true false; do
    dir="$out/$mode"
    mkdir "$dir"
    python3 relay.py "$dir" &
    relay=$!
    for i in {1..100}; do
        kill -0 "$relay"
        [ -f "$dir/ready" ] && break
        sleep .05
    done
    logopt="-Dlog4j.configuration=file:$k/config/tools-log4j.properties"
    if [[ $kv == 4.4.0 ]]; then logopt="-Dlog4j2.configurationFile=$k/config/tools-log4j2.yaml"; fi
    java "$logopt" -cp "$k/libs/*" Experiment.java "$mode" "$dir"
    kill "$relay"
    wait "$relay" || true
    unset relay
done
python3 - "$out" <<'PY'
import sys, json
from pathlib import Path
predictions = json.loads((Path(sys.argv[1]) / "predictions.json").read_text())
for mode in ("true","false"):
    d = Path(sys.argv[1]) / mode
    actions = [s.split()[-1] for s in (d / "produce.log").read_text().splitlines()]
    assert actions == ["drop", "forward"], actions
    count = int((d / "count").read_text())
    assert predictions[mode] == [count], (mode, count)
    print(f"Matched model: idempotence={mode}, replies={actions}, records={count}")
PY
