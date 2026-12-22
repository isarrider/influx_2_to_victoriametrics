#!/usr/bin/env bash
# Memory must not grow with the running time (2.6.0 did: about 3 MB per minute with the page open).
#
#   memory.sh <status URL> <seconds> <max MB>
#
# For a run started with I2VM_TEST_SAMPLE_MS=10: a second counts like 100 seconds. Refreshes the
# page all the time, as an open browser does, and reads the memory i2vm reports about itself.
set -euo pipefail
url=$1 secs=$2 max=$3
peak=0 end=$((SECONDS + secs)) next=0
while [ $SECONDS -lt $end ]; do
  read -r rss samples < <(curl -fsS "$url/api/status" | python3 -c '
import json, sys
h = json.load(sys.stdin).get("history") or [{}]
print(h[-1].get("rss_self", 0) // 1048576, len(h))')
  [ "$rss" -gt "$peak" ] && peak=$rss
  if [ $SECONDS -ge $next ]; then echo "  $((end - SECONDS)) s left: $rss MB, $samples samples in the page"; next=$((SECONDS + 10)); fi
  sleep 0.1
done
echo "memory: at most $peak MB"
[ "$samples" -ge 600 ] || { echo "FAIL: only $samples samples, the test did not run long enough"; exit 1; }
[ "$peak" -le "$max" ] || { echo "FAIL: $peak MB, more than $max MB"; exit 1; }
