#!/usr/bin/env bash
# 清空业务数据、重建 topic（分区数可传参）、重置消费组位点
#   ./scripts/reset.sh 3     -> 3 分区
#   ./scripts/reset.sh 12    -> 12 分区
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
KH=${KAFKA_HOME:-$HOME/kafka-home}
PARTS=${1:-3}
MYSQL=/opt/homebrew/opt/mysql@8.4/bin/mysql
TOPIC=seckill-order
GROUP=${GROUP:-order-consumer}

bash "$ROOT/scripts/stop.sh" >/dev/null 2>&1

"$KH/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:19092 --delete --topic $TOPIC >/dev/null 2>&1
for i in $(seq 1 20); do
  "$KH/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:19092 --list 2>/dev/null | grep -q "^$TOPIC$" || break
  sleep 0.5
done
"$KH/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:19092 --create --topic $TOPIC \
  --partitions "$PARTS" --replication-factor 1 >/dev/null
"$KH/bin/kafka-consumer-groups.sh" --bootstrap-server 127.0.0.1:19092 --delete --group $GROUP >/dev/null 2>&1

"$MYSQL" -h127.0.0.1 -P3307 -uroot volc_seckill -e "
TRUNCATE t_order; TRUNCATE t_order_item; TRUNCATE t_coupon_log;
UPDATE t_seckill_stock SET sold=0;"

echo "reset done: topic=$TOPIC partitions=$PARTS"
"$KH/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:19092 --describe --topic $TOPIC | head -1
