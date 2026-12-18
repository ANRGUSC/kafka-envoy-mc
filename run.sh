#!/usr/bin/env bash
set -eu
unset PYTHONOPTIMIZE
cd "$(dirname "$0")"
export PYTHONPATH="$PWD/.front/python"
export PATH="$PWD/.front/engine/target/release:$PATH"
python3 model.py "$@"
