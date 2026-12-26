#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

if [[ "${EUID}" -ne 0 ]]; then
  echo "Mini-NDN pilot must run as root: sudo -E ./run-pilot.sh" >&2
  exit 1
fi

: "${KITE_NFD_BIN:?set KITE_NFD_BIN to the isolated nfd binary}"
: "${KITE_NFDC_BIN:?set KITE_NFDC_BIN to the isolated nfdc binary}"
: "${KITEPRODUCER_BIN:?set KITEPRODUCER_BIN to the isolated kiteproducer binary}"
: "${KITERV_BIN:?set KITERV_BIN to the isolated kiterv binary}"

if [[ ! -x "$ROOT/apps/kite-pull-consumer" ]]; then
  echo "building standalone consumer"
  "$ROOT/apps/build-consumer.sh"
fi

STAMP="$(date +%Y%m%d-%H%M%S)"
RESULT_ROOT="${KITE_RESULT_ROOT:-$ROOT/results/$STAMP}"
mkdir -p "$RESULT_ROOT"

export KITE_SEED="${KITE_SEED:-1}"
export KITE_SPEED_MPS="${KITE_SPEED_MPS:-5}"
export KITE_DURATION_S="${KITE_DURATION_S:-40}"
export KITE_CONSUMER_NODE="${KITE_CONSUMER_NODE:-0}"
export KITE_TIMELINE="$RESULT_ROOT/mobility-timeline.json"
export KITE_CONSUMER_BIN="$ROOT/apps/kite-pull-consumer"

python3 "$ROOT/run_pilot.py" --generate-timeline-only

for variant in kite kite-nr; do
  export KITE_VARIANT="$variant"
  export KITE_RUN_DIR="$RESULT_ROOT/$variant"
  mkdir -p "$KITE_RUN_DIR"
  # Mini-NDN 0.7.0 parses sys.argv internally. Do not pass --scenario or other
  # unknown options. Experiment parameters are taken from the environment.
  python3 "$ROOT/run_pilot.py" --work-dir "/tmp/minindn-kite-abilene-$variant"
done

echo "pilot outputs: $RESULT_ROOT"
