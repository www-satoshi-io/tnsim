#!/usr/bin/env bash
# usedup-test.sh [path to tnsim] — checks the guard against chains running out of value.
# Starts a simulator whose chains can pay for about 1,300 transactions each, asks for a load that would need more, and
# expects: the load is ended early with a note, every transaction the probe saw is still good, a second run on the
# set is refused, and no chain's value in the state file has gone below zero (wrapped). Needs curl and python3.
set -euo pipefail
BIN=${1:-./tnsim} PORT=${PORT:-18091}
D=$(mktemp -d)
cleanup() { [ -n "${SIM:-}" ] && kill "$SIM" 2>/dev/null && wait "$SIM" 2>/dev/null; rm -rf "$D"; }
trap cleanup EXIT
"$BIN" -listen 127.0.0.1:$PORT -data "$D/archive" -state "$D/state" -chains-a 2000 -chain-value 120000 -workers 2 \
  -block-interval 5s -persist-base 1s > "$D/sim.log" 2>&1 &
SIM=$!
phase() { curl -s -m 2 127.0.0.1:$PORT/sim/phase; }
for _ in $(seq 100); do phase | grep -q '"phase": "idle"' && break; sleep 0.2; done
"$BIN" probe -asset http://127.0.0.1:$PORT -archive "$D/archive" -secs 150 > "$D/probe.log" 2>&1 &
PROBE=$!
sleep 2
curl -s -m 5 -X POST "127.0.0.1:$PORT/sim/run?ramp=50000:120&set=A" > /dev/null
for _ in $(seq 140); do sleep 1; phase | grep -q '"phase": "idle"' && break; done
phase | grep -E '"(aborted|note|txs|load_secs)"' | sed 's/^ */  /'
second=$(curl -s -m 5 -X POST "127.0.0.1:$PORT/sim/run?ramp=1000:5&set=A" | tr -d '\n')
echo "second run: $second"
kill "$PROBE" 2>/dev/null || true; wait "$PROBE" 2>/dev/null || true
status=$(grep ' bad ' "$D/probe.log" | tail -1)
echo "probe: $status"
kill "$SIM"; wait "$SIM" 2>/dev/null || true; SIM=
python3 - "$D/state" <<'PY'
import json, struct, sys
f = open(sys.argv[1], "rb"); hd = json.loads(f.readline()); f.seek(hd["blocks"] * 100, 1)
v = [struct.unpack_from("<Q", f.read(52), 32)[0] for _ in range(hd["chains"])]
print("chains %d: lowest value %d, highest %d, funding value %d" % (len(v), min(v), max(v), hd["chain_value"]))
sys.exit(0 if max(v) <= hd["chain_value"] and min(v) > 0 else 1)
PY
case "$second" in *"is used up"*) ;; *) echo "FAIL: the second run was not refused"; exit 1;; esac
grep -q 'the load was ended because chain' "$D/sim.log" || { echo "FAIL: the load was not ended by the guard"; exit 1; }
case "$status" in *"fetched+verified"*" bad 0, errors 0"*) ;; *) echo "FAIL: the probe saw bad transactions or errors"; exit 1;; esac
echo "PASS"
