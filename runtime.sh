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
    4.4.0) kh=f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb ;;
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
if [ ! -f "$k/.extracted-$kh" ]; then
    tar xzf "$k.tgz" -C "$cache"
    touch "$k/.extracted-$kh"
fi
