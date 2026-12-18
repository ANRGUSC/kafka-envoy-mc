#!/usr/bin/env bash
set -euo pipefail
unset PYTHONOPTIMIZE
cd "$(dirname "$0")"
cache="${XDG_CACHE_HOME:-$HOME/.cache}/kafka-envoy-mc"
mkdir -p "$cache" evidence
kv=${1:-3.9.1}
ev=${2:-1.33.2}
k="$cache/kafka_2.13-$kv"
envoy="$cache/envoy-$ev"
fetch() {
    local file=$1 url=$2 digest=$3
    if ! [ -f "$file" ]; then
        curl --retry 3 -fsSL "$url" -o "$file.part"
        echo "$digest  $file.part" | sha512sum -c -
        mv "$file.part" "$file"
    fi
    echo "$digest  $file" | sha512sum -c -
}
case "$kv" in
    3.9.1) kh=1ea204ba73411737a275429ca976d440f007ff0957b90b19be41dc5a4bae52617267769be9f0b5791714d0b3c4c760605bd426faea39edd90763585523fa2cfe ;;
    3.8.1) kh=b43fada353b7dca51c0f90acf594ec1ce06b2344c046d4059d4deab0615e0e3e76e92eccdbdfa1adad1fbde76c5f25e71acd0db013fb4b1778827448b5285edf ;;
    *) echo "Unsupported Kafka version"; exit 1 ;;
esac
case "$ev" in
    1.33.2) eh=fd1c8c4f766320da6b6e8580ce501d856ef2e2a98dc67a06738ca5c821ec73c80e0eef274bc12322ce38f5b4c71e52255e2340aa38766654070bbf6659056f09 ;;
    1.34.1) eh=b4f51eac2baa870e2b507f733a5d29fa247ba906f04e79dbeeacca5cf99ea112d4422f23bf2e72625dd60018a49e1475b1fc78488f1021489a70d992b2c4f3e9 ;;
    *) echo "Unsupported Envoy version"; exit 1 ;;
esac
echo "Kafka $kv / Envoy $ev"
fetch "$k.tgz" "https://archive.apache.org/dist/kafka/$kv/kafka_2.13-$kv.tgz" "$kh"
fetch "$envoy" "https://github.com/envoyproxy/envoy/releases/download/v$ev/envoy-$ev-linux-x86_64" "$eh"
chmod +x "$envoy"
tar xzf "$k.tgz" -C "$cache"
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
    java -Dlog4j.configuration="file:$k/config/tools-log4j.properties" -cp "$k/libs/*" Experiment.java "$mode" "$dir"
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
