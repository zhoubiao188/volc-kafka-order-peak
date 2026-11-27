#!/usr/bin/env bash
# 本地起一个 KRaft 单节点 Kafka（19092），模拟「火山引擎消息队列 Kafka 版」的 broker
set -uo pipefail
KH=${KAFKA_HOME:-$HOME/kafka-home}
DATA=/tmp/volc-kafka-data
CONF=/tmp/volc-kafka-kraft.properties
PORT=19092

if lsof -iTCP:$PORT -sTCP:LISTEN >/dev/null 2>&1; then
  echo "kafka already up on $PORT"
  exit 0
fi
[ -x "$KH/bin/kafka-server-start.sh" ] || { echo "KAFKA_HOME not found: $KH"; exit 1; }

mkdir -p "$DATA"
cat > "$CONF" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:19093
listeners=PLAINTEXT://127.0.0.1:19092,CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://127.0.0.1:19092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs=$DATA
num.partitions=3
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
num.network.threads=8
num.io.threads=16
log.retention.hours=2
EOF

[ -f "$DATA/meta.properties" ] || "$KH/bin/kafka-storage.sh" format -t "$("$KH/bin/kafka-storage.sh" random-uuid)" -c "$CONF" >/dev/null

nohup "$KH/bin/kafka-server-start.sh" "$CONF" > /tmp/volc-kafka.log 2>&1 &
for i in $(seq 1 40); do
  grep -q "Kafka Server started" /tmp/volc-kafka.log && break
  sleep 1
done
grep -q "Kafka Server started" /tmp/volc-kafka.log && echo "kafka started on $PORT" || { tail -20 /tmp/volc-kafka.log; exit 1; }
