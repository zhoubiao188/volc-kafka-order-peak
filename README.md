# volc-kafka-order-peak

用火山引擎「消息队列 Kafka 版」给秒杀下单接口削峰的完整可复现工程：同一台机器、同一个 MySQL，只把链路从**同步**改成**异步**，接口 QPS 从 252 涨到 8810，代价是订单落库延迟 22 秒。

同时把 4 个高频坑都做成了可复现的实验：逐单 RPC、位点先提交、重复消费、`acks=0` 丢单。

## 链路

```
同步（改造前）
  client → api ──风控 RPC 800ms──→ ┌─────────── MySQL 事务 ───────────┐
                                  │ 扣库存 订单 明细 发券 回写状态 │  816ms/请求
                                  └────────────────────────────────┘

异步（改造后）
  client → api ──扣库存 1 条 SQL──→ 返回 QUEUED (10ms)
                └──produce──→ Kafka ──→ consumer(批量 500) ──批量风控 + 批量落库
```

## 目录

```
src/main/java/com/example/volckafka/
  ApiServer.java     下单接口：/api/seckill/sync、/api/seckill/async、/api/order/{no}
  OrderConsumer.java 消费者：--batch / --commit / --idempotent / --threads / --risk-mode
  RiskServer.java    风控 mock：单笔 800ms，批量一批 800ms
  Db.java            HikariCP 连接池 + 库存分桶(10 桶)
bench/
  LoadGen.java       零依赖压测器（QPS / P50 / P95 / P99）
  bench.sh           全部实验一键复现
scripts/
  start-db.sh        独立 MySQL 实例（3307）+ 建表 + 20 万库存
  start-kafka.sh     KRaft 单节点 Kafka（19092）
  start.sh           起 risk / api / consumer，参数走环境变量
  reset.sh [分区数]  清表 + 重建 topic
```

## 快速开始

需要 JDK 17+、MySQL 8.x、Kafka 3.x（`KAFKA_HOME` 指向解压目录）。

```bash
mvn -q -DskipTests package

bash scripts/start-db.sh          # MySQL 3307 + schema + 20 万库存
bash scripts/start-kafka.sh       # Kafka 19092
bash scripts/reset.sh 3           # topic 3 分区
bash scripts/start.sh             # risk + api + consumer

curl -X POST 'http://127.0.0.1:18095/api/seckill/async?userId=12345'
curl -s http://127.0.0.1:18095/admin/metrics
curl -s http://127.0.0.1:18097/admin/metrics

bash bench/bench.sh               # 全部实验，约 15 分钟
bash bench/bench.sh s1 s2         # 只跑指定实验
```

## 实测数据

环境：Apple M1 Pro 8 核 / JDK 19 / Kafka 3.7.1 单 broker / MySQL 8.4.13 / 风控 mock 800ms。

| 实验 | 条件 | 结果 |
| --- | --- | --- |
| S0 同步链路 | 500 并发 10s | 252 QPS，P50 1703ms，P99 2531ms |
| S1 异步链路 | 100 并发 10s，3 分区 3 线程 | 8810 QPS，P50 8ms，P99 49ms |
| S1 落库 | 同上 | 88054 单排队，清空积压 45s，端到端均值 22.0s |
| S2 加分区 | 12 分区 12 线程，同样压力 | 清空积压 6s，端到端均值 3.7s |
| S3 逐单风控 | 消费线程内 for 循环调 RPC | 1.23 单/秒（批量调用 587 单/秒，差 475 倍） |
| S4 重复消费 | 新消费组重放同一批 | 券 15377 → 30254（多发 14877 张）；加幂等后 0 新增 |
| S5 位点先提交 | kill -9 消费者 | 丢 907 单（1~2 个批次）；`commit=after` 丢 0 |
| S6 acks=0 | 中途 kill broker 7s | 144483 受理 / 143993 入队，丢 490 单 |
| S7 acks=all | 同样的杀 broker | 104115 受理 / 104115 入队，丢 0，P99 38ms |

## 结论

1. 异步化把「让用户等 2.5 秒」换成「让系统等 22 秒」，吞吐提升 35 倍。
2. 消费侧天花板 = 分区数 × 单线程吞吐，加线程不加分区等于浪费。
3. 消费者里逐单调 RPC 会把异步化的收益全部还回去（475 倍差距）。
4. `commit=before` 与 `acks=0` 都是「平时看不出、事故时丢数据」的配置。
5. 唯一键只保护数据库，保护不了外部副作用（发券、扣积分），幂等必须做到业务层。

文章正文见 [docs/article.md](docs/article.md)。
