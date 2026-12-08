#!/usr/bin/env bash
# selftest.sh [path to tnsim] — end-to-end check on one machine, without Kafka.
# Starts a simulator on 127.0.0.1 with a temporary archive, runs a short load, and lets `tnsim probe` fetch and
# re-hash every announced transaction and verify every block from the archive files. Passes when the probe saw
# every generated transaction, found nothing bad and verified at least one block. Needs curl.
#   TPS=20000 SECS=20 PORT=18090 SET=A ./scripts/selftest.sh ./tnsim       (SET: A, or D for the two-output workload)
set -euo pipefail
BIN=${1:-./tnsim} TPS=${TPS:-20000} SECS=${SECS:-20} PORT=${PORT:-18090} SET=${SET:-A}
D=$(mktemp -d)
cleanup() { [ -n "${SIM:-}" ] && kill "$SIM" 2>/dev/null && wait "$SIM" 2>/dev/null; rm -rf "$D"; }
trap cleanup EXIT
"$BIN" -listen 127.0.0.1:$PORT -data "$D/archive" -state "$D/state" -chains-a 20000 -chains-d 20000 -block-interval 5s \
  -persist-base 1s > "$D/sim.log" 2>&1 &
SIM=$!
for _ in $(seq 100); do
  [ "$(curl -s -m 2 127.0.0.1:$PORT/sim/phase | grep -c '"phase": "idle"')" = 1 ] && break
  kill -0 $SIM 2>/dev/null || { cat "$D/sim.log"; echo "FAIL: the simulator exited"; exit 1; }
  sleep 0.2
done
"$BIN" probe -asset http://127.0.0.1:$PORT -archive "$D/archive" -secs $((SECS + 20)) > "$D/probe.log" 2>&1 &
PROBE=$!
sleep 2
curl -s -m 5 -X POST "127.0.0.1:$PORT/sim/run?ramp=$TPS:$SECS&set=$SET" > /dev/null
wait $PROBE && rc=0 || rc=$?
gen=$(curl -s -m 5 127.0.0.1:$PORT/sim/phase | sed -n 's/.*"generated": \([0-9]*\).*/\1/p')
sum=$(grep '^SUMMARY' "$D/probe.log" || true)
echo "simulator generated=$gen"
echo "probe     $sum"
fetched=$(echo "$sum" | sed -n 's/.*fetched_verified=\([0-9]*\).*/\1/p')
blocks=$(echo "$sum" | sed -n 's/.* blocks=\([0-9]*\).*/\1/p')
case "$sum" in *" bad=0 errors=0") ;; *) tail -5 "$D/probe.log"; echo "FAIL: the probe reports bad or failed reads"; exit 1;; esac
btxs=$(echo "$sum" | sed -n 's/.*block_txs=\([0-9]*\).*/\1/p')
# Every fetched transaction must also be in a verified block (block_txs counts one coinbase per block more). The
# funding transactions are generated before the probe connects, so "generated" is slightly higher than "fetched".
[ "$rc" = 0 ] && [ "${blocks:-0}" -ge 1 ] && [ "${fetched:-0}" -gt 0 ] && [ $((btxs - blocks)) = "$fetched" ] \
  && [ "$fetched" -le "$gen" ] && [ $((gen - fetched)) -le 1000 ] || { tail -5 "$D/probe.log"; echo "FAIL"; exit 1; }
echo "PASS"
