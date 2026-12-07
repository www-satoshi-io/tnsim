#!/usr/bin/env bash
# usedup-test.sh [path to tnsim] — checks what happens when chains run out of value.
# Part 1 starts a simulator whose chains can pay for about 1,300 transactions each above their reserve and asks for a
# load that would need more. Expected: the chains are retired as they get to their reserve, the load is ended with a
# note once a tenth of them are, the probe fetched transactions and every one of them was good, a second run at that
# rate is refused, and no chain's value in the state file has gone to zero or wrapped.
# Part 2 does the same on a set of two chains, where one top-up at a block cut is larger than a fixed reserve could
# cover: the simulator must close the run and stay up.
# Part 3 wears one chain of a healthy set down by hand (in the state file) and runs a load: that chain must be retired
# and the run must go on to its end. Needs curl and python3.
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
stop_sim() { kill "$SIM"; wait "$SIM" 2>/dev/null || true; SIM=; }
# chain_values <state file> <python expression over v (the chains' values) and hd (the file's head)>: prints and checks
chain_values() {
  python3 -c '
import json, struct, sys
f = open(sys.argv[1], "rb"); hd = json.loads(f.readline()); f.seek(hd["blocks"] * 100, 1)
v = [struct.unpack_from("<Q", f.read(52), 32)[0] for _ in range(hd["chains"])]
print("chains %d: chain 0 has %d, the others %d to %d; funding value %d" % (len(v), v[0], min(v[1:]), max(v[1:]), hd["chain_value"]))
sys.exit(0 if eval(sys.argv[2]) else 1)' "$1" "$2"
}
RES=$((4096 * 22)) # the reserve of a chain in the sets of parts 1 and 3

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
phase | grep -E '"(aborted|note|txs|load_secs|chains_retired)"' | sed 's/^ */  /'
second=$(run 50000:5)
echo "second run: $second"
sleep 3 # the probe's last block
kill "$PROBE"; wait "$PROBE" 2>/dev/null || true; PROBE=
sum=$(grep '^SUMMARY' "$D/probe.log" || true)
echo "probe: $sum"
fetched=$(echo "$sum" | sed -n 's/.*fetched_verified=\([0-9]*\).*/\1/p')
stop_sim
chain_values "$D/state" 'max(v) <= hd["chain_value"] and min(v) > 0' || fail "a chain's value went to zero or wrapped"
case "$second" in *"is used up"*) ;; *) fail "the second run was not refused";; esac
grep -q 'the load was ended because' "$D/sim.log" || fail "the load was not ended by the guard"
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
grep -q 'the load was ended because' "$D/sim.log" || fail "the load was not ended by the guard"
case "$second" in *"is used up"*) ;; *) fail "the second run was not refused";; esac
kill -0 "$SIM" 2>/dev/null || fail "the simulator exited"
stop_sim

echo "part 3: one worn chain in a healthy set"
sim3() {
  "$BIN" -listen 127.0.0.1:$PORT -state "$D/state3" -chains-a 2000 -workers 2 -block-interval 5s -persist-base 1s > "$D/sim.log" 2>&1 &
  SIM=$!
  ready
}
sim3
stop_sim
# chain 0 gets 50 transactions above its reserve
python3 -c '
import json, struct, sys
f = open(sys.argv[1], "r+b"); hd = json.loads(f.readline())
f.seek(f.tell() + hd["blocks"] * 100 + 32); f.write(struct.pack("<Q", int(sys.argv[2]) + 50 * 22))' "$D/state3" "$RES"
sim3
run 20000:15 > /dev/null
wait_idle 60
phase | grep -E '"(aborted|txs|chains_retired)"' | sed 's/^ */  /'
phase | grep -q '"aborted": false' || fail "the run did not go on to its end"
phase | grep -q '"chains_retired": 1,' || fail "expected exactly one retired chain"
grep -q 'chain 0 is down to its reserve' "$D/sim.log" || fail "the retired chain was not logged"
stop_sim
chain_values "$D/state3" "$((RES - 22)) <= v[0] < $RES and min(v[1:]) > $RES" || fail "chain 0 is not just under its reserve, or another chain is"
echo "PASS"
