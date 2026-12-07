#!/usr/bin/env bash
# usedup-test.sh [path to tnsim] — checks the guard against chains running out of value.
# Part 1 starts a simulator whose chains can pay for about 1,300 transactions each above their reserve, asks for a load
# that would need more, and expects: the load is ended early with a note, the probe fetched transactions and every one
# of them was good, a second run on the set is refused, and no chain's value in the state file has gone to zero or
# wrapped. Part 2 does the same on a set of two chains, where one top-up at a block cut is larger than a fixed reserve
# could cover: the simulator must close the run and stay up. Needs curl and python3.
set -euo pipefail
BIN=${1:-./tnsim} PORT=${PORT:-18091}
D=$(mktemp -d)
SIM='' PROBE=''
cleanup() {
  [ -n "$PROBE" ] && kill "$PROBE" 2>/dev/null
  [ -n "$SIM" ] && kill "$SIM" 2>/dev/null
  wait 2>/dev/null
  rm -rf "$D"
}
trap cleanup EXIT
fail() { echo "FAIL: $*"; exit 1; }
phase() { curl -s -m 2 127.0.0.1:$PORT/sim/phase || true; }
ready() { for _ in $(seq 150); do phase | grep -q '"phase": "idle"' && return 0; kill -0 "$SIM" 2>/dev/null || break; sleep 0.2; done; cat "$D/sim.log"; fail "the simulator did not get ready"; }
# wait_idle <seconds>: until the run is over; fails if the simulator exits meanwhile
wait_idle() { for _ in $(seq "$1"); do sleep 1; kill -0 "$SIM" 2>/dev/null || { tail -3 "$D/sim.log"; fail "the simulator exited"; }; phase | grep -q '"phase": "idle"' && return 0; done; fail "the run did not end"; }
run() { curl -s -m 5 -X POST "127.0.0.1:$PORT/sim/run?ramp=$1&set=A" | tr -d '\n'; }

echo "part 1: 2,000 chains"
"$BIN" -listen 127.0.0.1:$PORT -data "$D/archive" -state "$D/state" -chains-a 2000 -chain-value 120000 -workers 2 \
  -block-interval 5s -persist-base 1s > "$D/sim.log" 2>&1 &
SIM=$!
ready
"$BIN" probe -asset http://127.0.0.1:$PORT -archive "$D/archive" -secs 200 > "$D/probe.log" 2>&1 &
PROBE=$!
sleep 2
run 50000:120 > /dev/null
wait_idle 160
phase | grep -E '"(aborted|note|txs|load_secs)"' | sed 's/^ */  /'
second=$(run 1000:5)
echo "second run: $second"
sleep 3 # the probe's last block
kill "$PROBE"; wait "$PROBE" 2>/dev/null || true; PROBE=
sum=$(grep '^SUMMARY' "$D/probe.log" || true)
echo "probe: $sum"
fetched=$(echo "$sum" | sed -n 's/.*fetched_verified=\([0-9]*\).*/\1/p')
kill "$SIM"; wait "$SIM" 2>/dev/null || true; SIM=
python3 - "$D/state" <<'PY'
import json, struct, sys
f = open(sys.argv[1], "rb"); hd = json.loads(f.readline()); f.seek(hd["blocks"] * 100, 1)
v = [struct.unpack_from("<Q", f.read(52), 32)[0] for _ in range(hd["chains"])]
print("chains %d: lowest value %d, highest %d, funding value %d" % (len(v), min(v), max(v), hd["chain_value"]))
sys.exit(0 if max(v) <= hd["chain_value"] and min(v) > 0 else 1)
PY
case "$second" in *"is used up"*) ;; *) fail "the second run was not refused";; esac
grep -q 'the load was ended because chain' "$D/sim.log" || fail "the load was not ended by the guard"
case "$sum" in *" bad=0 errors=0") ;; *) tail -3 "$D/probe.log"; fail "the probe saw bad transactions or errors, or gave no summary";; esac
[ "${fetched:-0}" -gt 0 ] || fail "the probe fetched nothing"

echo "part 2: 2 chains"
"$BIN" -listen 127.0.0.1:$PORT -chains-a 2 -chain-value 2000000 -workers 2 -persist-base 1s > "$D/sim.log" 2>&1 &
SIM=$!
ready
run 20000:120 > /dev/null
wait_idle 160
phase | grep -E '"(aborted|note|txs|topups)"' | sed 's/^ */  /'
second=$(run 1000:5)
echo "second run: $second"
grep -q 'the load was ended because chain' "$D/sim.log" || fail "the load was not ended by the guard"
case "$second" in *"is used up"*) ;; *) fail "the second run was not refused";; esac
kill -0 "$SIM" 2>/dev/null || fail "the simulator exited"
echo "PASS"
