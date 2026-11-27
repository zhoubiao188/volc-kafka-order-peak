#!/usr/bin/env bash
# 全部实验一把跑完。用法：bash bench/bench.sh [s0 s1 ...]，不带参数=全跑
# 每段都会 reset（清表 + 重建 topic），每段用独立消费组名，避免消费组卡在 rebalancing。
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
KH=${KAFKA_HOME:-$HOME/kafka-home}
MYSQL=/opt/homebrew/opt/mysql@8.4/bin/mysql
mkdir -p "$ROOT/logs"
OUT=$ROOT/logs/bench-$(date +%Y%m%d-%H%M%S).txt
exec > >(tee -a "$OUT") 2>&1

api_metrics()  { curl -s http://127.0.0.1:18095/admin/metrics; }
cons_metrics() { curl -s http://127.0.0.1:18097/admin/metrics; }
jget() { python3 -c "import sys,json;print(json.load(sys.stdin).get('$1',0))"; }
sql() { "$MYSQL" -h127.0.0.1 -P3307 -uroot volc_seckill -N -e "$1"; }
banner() { echo; echo "==================== $* ===================="; }

drain() { # $1=目标条数 $2=超时秒
  local target=$1 timeout=${2:-300} t0=$(date +%s)
  while true; do
    local c=$(cons_metrics | jget consumed 2>/dev/null || echo 0)
    local el=$(( $(date +%s) - t0 ))
    if [ "${c:-0}" -ge "$target" ]; then echo "  drain: ${c}/${target} 用时 ${el}s"; return 0; fi
    if [ "$el" -ge "$timeout" ]; then echo "  drain: 超时 ${c}/${target} 用了 ${el}s"; return 1; fi
    sleep 2
  done
}

topic_total() {
  "$KH/bin/kafka-get-offsets.sh" --bootstrap-server 127.0.0.1:19092 --topic seckill-order 2>/dev/null \
    | awk -F: '{s+=$3} END{print s+0}'
}
wait_caught_up() { # $1=group $2=超时秒
  local g=$1 timeout=${2:-240} t0=$(date +%s)
  while true; do
    local lag=$("$KH/bin/kafka-consumer-groups.sh" --bootstrap-server 127.0.0.1:19092 --describe --group "$g" 2>/dev/null \
      | awk 'NR>1 && $6 ~ /^[0-9]+$/ {s+=$6} END{print s+0}')
    local el=$(( $(date +%s) - t0 ))
    if [ "${lag:-0}" = "0" ]; then echo "  caught up in ${el}s (lag=0)"; return 0; fi
    if [ "$el" -ge "$timeout" ]; then echo "  NOT caught up: lag=$lag after ${el}s"; return 1; fi
    sleep 3
  done
}

# ---------------------------------------------------------------- S0 同步链路
s0() {
  banner "S0 同步链路：风控 800ms + 一个事务 5 条 SQL（500 并发 / 10s）"
  bash scripts/reset.sh 3 >/dev/null
  GRP="s0-$(date +%s)"; CONSUMER_ARGS="--group=$GRP" bash scripts/start.sh >/dev/null 2>&1; sleep 3
  java bench/LoadGen.java --host=http://127.0.0.1:18095 --path='/api/seckill/sync?userId=%d' \
       --threads=500 --seconds=10 --timeout=60000
  echo "  api: $(api_metrics)"
  echo "  db:  orders=$(sql 'select count(*) from t_order') coupons=$(sql 'select count(*) from t_coupon_log')"
}

# ---------------------------------------------------------------- S1 异步链路
s1() {
  banner "S1 异步链路：扣库存 + 投 Kafka（100 并发 / 10s），3 分区 3 消费线程"
  bash scripts/reset.sh 3 >/dev/null
  GRP="s1-$(date +%s)"; CONSUMER_ARGS="--group=$GRP" bash scripts/start.sh >/dev/null 2>&1; sleep 3
  java bench/LoadGen.java --host=http://127.0.0.1:18095 --path='/api/seckill/async?userId=%d' \
       --threads=100 --seconds=10 --timeout=60000
  local acc=$(api_metrics | jget accepted)
  echo "  api: $(api_metrics)"
  drain "$acc" 400
  echo "  consumer: $(cons_metrics)"
  echo "  db:  orders=$(sql 'select count(*) from t_order') coupons=$(sql 'select count(*) from t_coupon_log')"
}

# ---------------------------------------------------------------- S2 分区数
s2() {
  banner "S2 分区 12 + 12 消费线程（同样的 100 并发 / 10s）"
  bash scripts/reset.sh 12 >/dev/null
  GRP="s2-$(date +%s)"; CONSUMER_ARGS="--group=$GRP --threads=12" bash scripts/start.sh >/dev/null 2>&1; sleep 3
  java bench/LoadGen.java --host=http://127.0.0.1:18095 --path='/api/seckill/async?userId=%d' \
       --threads=100 --seconds=10 --timeout=60000
  local acc=$(api_metrics | jget accepted)
  echo "  api: $(api_metrics)"
  drain "$acc" 400
  echo "  consumer: $(cons_metrics)"
  echo "  db:  orders=$(sql 'select count(*) from t_order')"
}

# ---------------------------------------------------------------- S3 逐单风控
s3() {
  banner "S3 消费者 for 循环里逐单调风控（batch=10 / 单线程）"
  bash scripts/reset.sh 3 >/dev/null
  GRP="s3-$(date +%s)"
  CONSUMER_ARGS="--group=$GRP --threads=1 --risk-mode=per-order --batch=10" bash scripts/start.sh >/dev/null 2>&1
  sleep 3
  for i in $(seq 1 10); do curl -s -X POST "http://127.0.0.1:18095/api/seckill/async?userId=$((700000+i))" >/dev/null; done
  sleep 20
  echo "  20s 后: $(cons_metrics)   (共 10 条消息)"
  bash scripts/stop.sh >/dev/null 2>&1
}

# ---------------------------------------------------------------- S4 幂等
s4() {
  banner "S4 重复消费：换一个新消费组从头重放同一批订单，无幂等 vs 有幂等"
  bash scripts/reset.sh 3 >/dev/null
  GRP="s4-$(date +%s)"; CONSUMER_ARGS="--group=$GRP" bash scripts/start.sh >/dev/null 2>&1; sleep 3
  java bench/LoadGen.java --host=http://127.0.0.1:18095 --path='/api/seckill/async?userId=%d' \
       --threads=20 --seconds=3 --timeout=60000 >/dev/null
  local acc=$(api_metrics | jget accepted)
  drain "$acc" 200
  echo "  第一次消费($acc 单): orders=$(sql 'select count(*) from t_order') coupons=$(sql 'select count(*) from t_coupon_log')"

  bash scripts/stop.sh >/dev/null 2>&1
  CONSUMER_ARGS="--idempotent=false --group=r-raw-$(date +%s)" bash scripts/start.sh >/dev/null 2>&1; sleep 3
  sleep 25
  echo "  无幂等重放后: orders=$(sql 'select count(*) from t_order') coupons=$(sql 'select count(*) from t_coupon_log')"
  echo "     consumer: $(cons_metrics)"

  bash scripts/stop.sh >/dev/null 2>&1
  CONSUMER_ARGS="--idempotent=true --group=r-idem-$(date +%s)" bash scripts/start.sh >/dev/null 2>&1; sleep 3
  sleep 25
  echo "  有幂等重放后: orders=$(sql 'select count(*) from t_order') coupons=$(sql 'select count(*) from t_coupon_log')"
  echo "     consumer: $(cons_metrics)"
}

# ---------------------------------------------------------------- S5 位点先提交
committed_sum() {
  "$KH/bin/kafka-consumer-groups.sh" --bootstrap-server 127.0.0.1:19092 --describe --group "$1" 2>/dev/null \
    | awk 'NR>1 && $4 ~ /^[0-9]+$/ {s+=$4} END{print s+0}'
}
kill_case() { # $1=commit模式
  local mode=$1
  bash scripts/reset.sh 3 >/dev/null
  GRP="s5${mode}-$(date +%s)"
  CONSUMER_ARGS="--group=$GRP --commit=$mode" bash scripts/start.sh >/dev/null 2>&1; sleep 3
  java bench/LoadGen.java --host=http://127.0.0.1:18095 --path='/api/seckill/async?userId=%d' \
       --threads=50 --seconds=8 --timeout=60000 >/dev/null
  local acc=$(api_metrics | jget accepted)
  sleep 2
  pkill -9 -f "volc-kafka-order-peak.jar consumer" 2>/dev/null
  sleep 4
  local cm=$(committed_sum "$GRP") tot=$(topic_total) db=$(sql 'select count(*) from t_order')
  local lost=$(( cm - db > 0 ? cm - db : 0 ))
  echo "  commit=$mode  accepted=$acc  kafka_total=$tot  已提交位点=$cm  已落库=$db  位点已提交但没落库(丢失)=$lost"
  bash scripts/stop.sh >/dev/null 2>&1
}
s5() {
  banner "S5 位点提交顺序：kill -9 消费者，commit=after vs commit=before"
  kill_case after
  kill_case before
}

# ---------------------------------------------------------------- S6 acks=0
s6() {
  banner "S6 生产者 acks=0 + retries=0：broker 抖 7 秒，丢多少单"
  bash scripts/reset.sh 3 >/dev/null
  GRP="s6-$(date +%s)"
  API_ARGS="--acks=0 --idempotent=false" CONSUMER_ARGS="--group=$GRP" bash scripts/start.sh >/dev/null 2>&1; sleep 3
  ( java bench/LoadGen.java --host=http://127.0.0.1:18095 --path='/api/seckill/async?userId=%d' \
      --threads=50 --seconds=15 --timeout=60000 > /tmp/lg-s6.txt 2>&1 ) &
  local lg=$!
  sleep 4
  echo "  -- 杀掉 broker --"
  pkill -f "kafka.Kafka" 2>/dev/null; sleep 3
  bash scripts/start-kafka.sh
  wait $lg
  tail -4 /tmp/lg-s6.txt
  local acc=$(api_metrics | jget accepted)
  echo "  api: $(api_metrics)"
  wait_caught_up "$GRP" 240
  local tot=$(topic_total)
  echo "  accepted=$acc  kafka_total=$tot  丢失=$((acc - tot))  db_orders=$(sql 'select count(*) from t_order')"
}

# ---------------------------------------------------------------- S7 acks=all
s7() {
  banner "S7 acks=all + 幂等生产者（默认参数）：broker 抖 7 秒"
  bash scripts/reset.sh 3 >/dev/null
  GRP="s7-$(date +%s)"
  API_ARGS="--acks=all" CONSUMER_ARGS="--group=$GRP" bash scripts/start.sh >/dev/null 2>&1; sleep 3
  ( java bench/LoadGen.java --host=http://127.0.0.1:18095 --path='/api/seckill/async?userId=%d' \
      --threads=50 --seconds=15 --timeout=90000 > /tmp/lg-s7.txt 2>&1 ) &
  local lg=$!
  sleep 4
  echo "  -- 杀掉 broker --"
  pkill -f "kafka.Kafka" 2>/dev/null; sleep 3
  bash scripts/start-kafka.sh
  wait $lg
  tail -4 /tmp/lg-s7.txt
  local acc=$(api_metrics | jget accepted)
  echo "  api: $(api_metrics)"
  wait_caught_up "$GRP" 300
  local tot=$(topic_total)
  echo "  accepted=$acc  kafka_total=$tot  丢失=$((acc - tot))  db_orders=$(sql 'select count(*) from t_order')"
}

SECTIONS=${*:-s0 s1 s2 s3 s4 s5 s6 s7}
for s in $SECTIONS; do $s; done
bash scripts/stop.sh >/dev/null 2>&1
echo; echo "输出已保存: $OUT"
