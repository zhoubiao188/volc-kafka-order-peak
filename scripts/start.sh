#!/usr/bin/env bash
# 起 risk + api + consumer 三个进程；参数通过环境变量传，方便 bench 里换配置重跑
#   API_ARGS="--acks=0 --idempotent=false" CONSUMER_ARGS="--commit=before" ./scripts/start.sh
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
JAR=$ROOT/target/volc-kafka-order-peak.jar
JAVA=${JAVA:-java}
mkdir -p "$ROOT/logs"

[ -f "$JAR" ] || { echo "jar not found, run: mvn -q -DskipTests package"; exit 1; }

bash "$ROOT/scripts/stop.sh" >/dev/null 2>&1

start_one() {
  local name=$1; shift
  local opts=$1; shift
  # shellcheck disable=SC2086
  nohup $JAVA $opts -jar "$JAR" "$@" > "$ROOT/logs/$name.log" 2>&1 &
  echo $! > "$ROOT/logs/$name.pid"
}

start_one risk "${RISK_OPTS:--Xmx256m}" risk
sleep 0.5
start_one api "${API_OPTS:--Xmx512m}" api ${API_ARGS:-}
sleep 0.5
start_one consumer "${CONSUMER_OPTS:--Xmx512m}" consumer ${CONSUMER_ARGS:-}

for i in $(seq 1 40); do
  curl -s http://127.0.0.1:18096/health >/dev/null 2>&1 \
    && curl -s http://127.0.0.1:18095/health >/dev/null 2>&1 \
    && curl -s http://127.0.0.1:18097/health >/dev/null 2>&1 && break
  sleep 0.5
done
echo -n "api:      "; curl -s http://127.0.0.1:18095/admin/metrics; echo
echo -n "consumer: "; curl -s http://127.0.0.1:18097/admin/metrics; echo
echo -n "risk:     "; curl -s http://127.0.0.1:18096/admin/metrics; echo
