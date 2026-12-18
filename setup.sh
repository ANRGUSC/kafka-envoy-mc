#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")"
rev=1e12dfcf3b85180473ea8a54c7165e9869d92887
if [ ! -d .front/.git ]; then
  git clone https://github.com/ANRGUSC/stateright-frontends.git .front
fi
git -C .front checkout --detach "$rev"
cargo build --locked --release --manifest-path .front/engine/Cargo.toml --bin stateright-engine
