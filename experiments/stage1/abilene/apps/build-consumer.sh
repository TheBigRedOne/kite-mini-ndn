#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"
g++ -std=c++17 -O2 -Wall -Wextra \
  kite-pull-consumer.cpp -o kite-pull-consumer \
  $(pkg-config --cflags --libs libndn-cxx) -lboost_system
echo "built $ROOT/kite-pull-consumer"
