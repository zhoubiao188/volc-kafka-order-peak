#!/usr/bin/env bash
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
for n in api consumer risk; do
  if [ -f "$ROOT/logs/$n.pid" ]; then
    kill "$(cat "$ROOT/logs/$n.pid")" 2>/dev/null
    rm -f "$ROOT/logs/$n.pid"
  fi
done
pkill -f "volc-kafka-order-peak.jar" 2>/dev/null
sleep 1
echo "app stopped"
