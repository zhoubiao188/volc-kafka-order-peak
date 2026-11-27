# 2.5 秒变 8 毫秒，但订单要等 22 秒才落库：火山引擎 Kafka 削峰实战

秒杀接口的改造，最容易犯的错是以为「加个队列就完事了」。

我拿一个真实的 Java 下单链路做了三组实验：同一个接口、同一台机器、同一个 MySQL，只把链路从同步改成异步，QPS 从 **252 涨到 8810**，P99 从 **2531ms 降到 49ms**。但同一批压测里，用户下单 22 秒之后订单才真正落库；消费者进程被 kill -9 一次，丢了 900 单；生产者换一个 `acks=0`，broker 抖 7 秒，490 单凭空消失。

这篇把收益和账单一起算清楚。

## 一、先上结论

| 维度 | 同步链路 | 异步链路（Kafka 削峰） |
| --- | --- | --- |
| 接口 QPS（500 并发） | 252 | 8810（100 并发即可打满） |
| 接口 P50 / P99 | 1703ms / 2531ms | 8ms / 49ms |
| 单请求在服务端占用 | 816ms | 10ms |
| 订单真正落库 | 同步完成，0 延迟 | 平均 22.0 秒（3 分区）→ 3.7 秒（12 分区） |
| 依赖的下游 | 风控 + MySQL 全程在线 | 风控 + MySQL 可以短时抖动 |

一句话：**异步化不是把慢变快，是把「让用户等」换成「让系统等」**。而系统能等多久，取决于你队列下游的并行度——也就是分区数。

测试环境（全部本机实测，不是估算）：

- Apple M1 Pro 8 核 / 32G，JDK 19
- Kafka 3.7.1（KRaft 单 broker，模拟火山引擎「消息队列 Kafka 版」实例）
- MySQL 8.4.13（模拟「云数据库 MySQL 版」，3307 端口独立实例，buffer pool 512M）
- 风控 mock：单笔 800ms，批量接口一批 800ms（后文解释这个建模）
- 客户端：零依赖 Java HttpServer + Kafka 官方客户端 + 自写的压测器

## 二、那个 800ms 的风控，卡在哪

下单链路里有一堆「必须做但很慢」的动作：

1. 风控调用（三方 RPC）
2. 扣库存
3. 写订单
4. 写订单明细
5. 发券
6. 回写订单状态

真实现场里第 1 步就吃掉 800ms 很正常（黑名单 + 图计算 + 设备指纹，300~800ms 是常态）。第 2~6 步在一个事务里，每条 SQL 1.5ms 左右，加起来 8ms。

同步实现大概长这样：

```java
// 同步链路：风控 RPC 直接串在请求里
if (!risk(userId)) {                       // 800ms
    return "RISK_REJECT";
}
try (Connection c = Db.get()) {
    c.setAutoCommit(false);
    deduct(c, skuId, bucket);              // 1) 扣库存
    insertOrder(c, orderNo, userId);       // 2) 订单
    insertItem(c, orderNo, skuId);         // 3) 明细
    insertCoupon(c, orderNo, userId);      // 4) 发券
    updateStatus(c, orderNo, "PAID");      // 5) 回写状态
    c.commit();
}
```

问题不在于 800ms 本身，而在于这 800ms 是**串行占用**的：一个请求占一个线程 816ms，接口线程池 220 个，理论天花板就是 220 ÷ 0.816 ≈ **270 QPS**。

实测 500 并发压 10 秒：

```
threads=500 elapsed=12229ms total=3086 ok=3086 fail=0 qps=252
latency(ms) p50=1703 p90=2258 p95=2298 p99=2531 max=2573
```

252 QPS，一半人等了 1.7 秒以上。而且这还是风控没抖、MySQL 没抖的「理想状态」。风控一旦 P99 抖到 3 秒，这个接口就是雪崩的第一张牌。

## 三、拆链路：把 800ms 挪出请求

改造的原则只有一条：**请求里只留「必须立刻知道结果」的动作**。

对秒杀来说，必须立刻知道的是「还有没有货」。其余（写单、发券、风控）都可以晚几百毫秒~几秒。

```java
// 异步链路：只剩一条 SQL + 一次投递
try (Connection c = Db.get()) {
    c.setAutoCommit(true);
    if (deduct(c, skuId, bucket) == 0) {   // 条件更新，防超卖
        return "SOLD_OUT";
    }
}
producer.send(new ProducerRecord<>(TOPIC, String.valueOf(userId), event));
return "QUEUED";                            // 立刻返回，订单号先给用户
```

库存扣减留在同步链路，是因为它是**唯一不能事后补偿**的动作：先把货占住，后面的失败还能退，先放行再去抢货就只能超卖。

风控去哪了？搬到消费者里，**按批调**：

```java
// 消费者：一批 500 单，一次风控 RPC
riskBatch(evs.size());
```

这里的建模要说清楚：mock 风控的批量接口「一批固定 800ms」。等价于单笔 1.6ms——比同步链路每单一次 800ms 便宜两个数量级。这不是作弊，而是异步化真正赚钱的地方：**固定开销被批量摊薄了**。

实测 100 并发压 10 秒：

```
threads=100 elapsed=9995ms total=88054 ok=88054 fail=0 qps=8810
latency(ms) p50=8 p90=18 p95=26 p99=49 max=249
accepted=88054  avgAsyncMs=10.31  avgProduceMs=0.25
```

**8810 QPS，P99 49ms**，单请求服务端耗时 10.31ms（其中投递 0.25ms，剩下是扣库存那条 SQL 和 HTTP 开销）。同样的机器，同样的 MySQL，35 倍。

## 四、账单来了：8 万个订单排队 45 秒

接口是快了，但 88054 个订单不会凭空消失。3 个分区、3 个消费线程，每个线程一批 500 条、每批约 851ms：

```
drain: 88054/88054 用时 45s
consumer: {"consumed":88054,"batches":184,"avgBatchMs":851.36,
           "avgRiskMs":805.22,"avgE2eMs":22014.75}
```

- 单个消费线程吞吐：500 ÷ 0.851 ≈ **587 单/秒**
- 3 个线程：≈ **1760 单/秒**
- 生产端 8810 单/秒，消费端 1760 单/秒，**积压速度 7000 单/秒**
- 用户从「下单成功」到「订单真正在库里」，平均 **22 秒**

这就是异步化的真实代价。如果你的业务方要求「下单成功就必须能立刻查到订单」，那 22 秒是不能接受的——要么加分区，要么改成「先落库再异步做风控」的混合方案。

## 五、分区数就是消费侧的天花板

Kafka 里**一个分区同一时刻只能被一个消费线程消费**，所以消费并行度 = min(分区数, 消费线程数)。

把 topic 从 3 分区改成 12 分区、消费线程同步改成 12 个，同样 100 并发压 10 秒：

```
threads=100 elapsed=9997ms total=75106 ok=75106 fail=0 qps=7513
latency(ms) p50=10 p90=20 p95=27 p99=62 max=601
drain: 75106/75106 用时 6s
consumer: {"batches":205,"avgBatchMs":848.6,"avgE2eMs":3676.9}
```

| | 3 分区 / 3 线程 | 12 分区 / 12 线程 |
| --- | --- | --- |
| 清空积压耗时 | 45s | 6s |
| 端到端平均延迟 | 22.0s | 3.7s |
| 单线程批耗时 | 851ms | 849ms |

单线程效率没变（849ms vs 851ms），但并行度翻了 4 倍。**如果你只加消费线程不加分区，多出来的线程会全程空转**——这是我在真实现场见过最多的错配。

另外提醒一句：分区数不是越多越好。分区多了，broker 的文件句柄、副本同步、rebalance 时间都会涨；更重要的是**分区扩容会打乱 key 的哈希分布**，`key=userId` 的顺序保证在扩容前后不再成立。所以分区数要在建 topic 时就按「峰值消费速率 ÷ 单线程吞吐」算够，宁可多留 2~3 倍余量。

## 六、坑 1：消费者里 for 循环调风控，批量的意义被吃掉

第一版消费者我写成了这样（很多人会这么写）：

```java
for (OrderEvent e : events) {
    if (!risk(e.userId)) { skip(e); }      // 每单一次 RPC
    ...
}
```

一批 10 条消息的实测：

```
20s 后: {"consumed":10,"batches":2,"avgBatchMs":4069,
         "avgRiskMs":4039,"avgE2eMs":6329}
```

单线程吞吐 **1.23 单/秒**，比批量调用（587 单/秒）慢 **475 倍**。你辛辛苦苦把接口从 816ms 干到 10ms，消费者里一行 for 循环把它全还回去了。

正确的做法是让下游支持批量：一次 RPC 校验 N 单，返回 `pass[]` / `reject[]`。如果风控方不支持批量，那就用固定大小的并发池去并发调（比如 32 并发），但**绝不能在消费线程里串行 for 循环**。

## 七、坑 2：位点先提交，kill -9 丢 900 单

消费端的提交顺序有两种写法，看起来都能跑：

```java
ConsumerRecords recs = consumer.poll(...);
if (commitBefore) consumer.commitSync();   // 先提交，再处理
process(recs);
if (!commitBefore) consumer.commitSync();  // 先处理，再提交
```

压测到一半，`kill -9` 掉消费者进程，然后对比「已提交位点」和「真正落库的行数」：

```
commit=after   accepted=81386  已提交位点=14023  已落库=14023  丢失=0
commit=before  accepted=75419  已提交位点=14415  已落库=13508  丢失=907
```

`commit=before` 丢了 **907 单**——正好是 1~2 个批次（每批 500）。进程被 kill 时，这一批的位点已经提交了，但数据一条都没写进 MySQL，重启后 Kafka 认为「这批我消费过了」，永远不会再投递。多跑几次这个数字在 **907 ~ 1500** 之间浮动（2~3 个批次）。

`commit=after` 的语义是**至少一次**：崩溃后可能重复消费，但不会丢。生产环境只有这一个正确答案。

补充一句：`enable.auto.commit=true` 本质也是 `commit=before`，因为它是按时间间隔提交，提交时你手上的那批可能还没处理完。所以**必须手动提交**。

## 八、坑 3：重放一次，多发 1.5 万张券

至少一次语义的另一面是重复消费。我用一个新消费组从头重放同一批订单（现实中对应：位点重置、rebalance 抖动、消费者重启）：

```
第一次消费(15377 单): orders=15377  coupons=15377

无幂等重放后: orders=15377  coupons=30254      ← 券多了 14877 张
     consumer: {"consumed":14877,"batches":32,"dupSkipped":0,"failed":1}

有幂等重放后: orders=15377  coupons=30254      ← 券一张没多
     consumer: {"consumed":15377,"dupSkipped":15377}
```

注意 `orders` 一直是 15377——因为订单表有唯一键 `uk_order_no`，`INSERT IGNORE` 挡住了重复。**但券表没有唯一键**（模拟真实的「券系统 RPC」），于是重放一次就真真切切多发了 14877 张券。

这里的教训是：**数据库唯一键只能保护数据库，保护不了外部副作用**。发券、扣积分、发短信、调三方支付，全都要幂等。我的做法是落库前先批量查一次：

```java
Set<String> existing = existingOrders(c, evs);   // SELECT order_no ... WHERE order_no IN (...)
if (idempotent) dupSkipped.addAndGet(existing.size());
for (Ev e : evs) if (!existing.contains(e.orderNo)) fresh.add(e);
```

500 个 `IN` 参数、一次往返、走唯一索引，一批只多 1ms。生产上更稳的是「幂等表 + 唯一键」，把 `orderNo` 先插进去，插成功才做副作用。

## 九、坑 4：acks=0，broker 抖 7 秒，490 单凭空消失

为了追低延迟，有人会把生产者改成 `acks=0, retries=0`——发出去就不管了，延迟确实低（`avgProduceMs=0.08`）。我在压测中途杀掉 broker，3 秒后重新拉起：

```
threads=50 total=144483 ok=144483 fail=0 qps=...   ← 接口 100% 成功
accepted=144483  kafka_total=143993  丢失=490
```

**接口全部返回 200，Kafka 里少了 490 单**。这个数字随抖动时长和批次大小浮动，另一轮 15 秒的压测里是 6859 单，但它从来不是 0。

换成 `acks=all` + 幂等生产者（`enable.idempotence=true`），同样的杀 broker 动作：

```
accepted=104115  kafka_total=104115  丢失=0
latency(ms) p50=5 p90=11 p95=17 p99=38 max=239
```

**0 丢失，P99 38ms**。为什么接口没变慢？因为 32MB 的发送缓冲把这几秒的消息全接住了，broker 回来后一次性补发。这就是 `acks=all` + 幂等的正确姿势：

| 参数 | 建议值 | 原因 |
| --- | --- | --- |
| `acks` | `all` | 至少所有 ISR 落盘 |
| `enable.idempotence` | `true` | 重试不产生重复消息 |
| `retries` | 保持默认（很大） | 幂等开启后由客户端管理 |
| `max.in.flight.requests.per.connection` | ≤5 | 幂等模式下必须 ≤5 |
| `delivery.timeout.ms` | 120000 | 缓冲能扛多久的重试 |
| `linger.ms` | 5 | 攒批，和延迟折中 |
| `max.block.ms` | 1000（异步链路） | broker 不可用时快速失败，别堵住接口线程 |

最后一行是血泪：`max.block.ms` 默认 **60 秒**，broker 挂掉时 `send()` 会在这里阻塞，几秒内就能把接口线程池全部堵死。异步链路宁可**快速失败 + 返回 503 让用户重试**，也不要让线程堆在 `send()` 上：

```java
try {
    producer.send(record, callback);
} catch (Exception e) {
    rollbackStock(skuId, bucket);          // 把库存还回去
    return 503;                            // 让调用方重试
}
```

## 十、在火山引擎上怎么落

本地用单 broker 复现的是行为，上云要配的是容量。我在火山引擎上的对应关系：

| 本机 | 火山引擎 |
| --- | --- |
| Kafka 3.7.1 单 broker | 消息队列 Kafka 版（3 副本起步） |
| MySQL 3307 | 云数据库 MySQL 版（高可用版） |
| 3 个 Java 进程 | 云服务器 ECS（或容器服务 VKE） |
| 压测器 LoadGen | 负载均衡 CLB 后面的压测机 |

**消息队列 Kafka 版**的落地要点：

1. 建 Topic 时把分区数按公式算足：`峰值生产 TPS ÷ 单线程消费吞吐 ÷ 0.7`。本文里单线程 587 单/秒，峰值 8800 单/秒，算出来至少 21 个分区，我实验里用 12 个是因为只压了 10 秒。
2. 消费组开**消费堆积（Lag）监控**，云监控里配两条告警：Lag 持续 60 秒 > 1 万、Lag 增速 > 0。前者说明消费能力不足，后者说明在雪崩。
3. 生产者侧把 `acks=all` + 幂等打开，`max.block.ms` 调到 1000，`delivery.timeout.ms` 按业务能接受的最大重试窗口设。
4. 消息保留时长别用默认 7 天那么长——秒杀订单事件 24 小时足够，占的存储和索引都是钱。

**云数据库 MySQL 版**的落地要点：

1. 落库用批量 `executeBatch` + `rewriteBatchedStatements=true`，500 条一批，实测一批 500 行耗时 10~20ms。
2. 订单号、券流水都要有唯一键，让数据库做最后一道幂等防线。
3. 消费者线程数 × 每线程连接数 ≤ 连接池上限，别把连接池打满后反过来拖慢 API 侧的扣库存。

## 十一、什么时候不该上队列

这篇不是「Kafka 万能」文，反过来我要说清楚边界：

- **结果必须同步可见的业务不能异步化**。下单成功就要立刻能查到订单详情的，22 秒的延迟会直接变成客诉。要么把查询链路做成「先查 Redis/本地缓存」，要么接受同步写单 + 异步做风控。
- **流量本身不大就别上**。252 QPS 都打不满的系统，加一个 Kafka 只是多了一个会挂的组件。
- **消费端没有幂等能力就先别上**。第七、八节的 907 单和 14877 张券，都是「上了队列才发现没做幂等」的典型代价。
- **下游是强一致的账务**。资金类操作走队列，一定要有对账兜底，不能只靠「至少一次」。

## 十二、仓库

完整工程（Java 17 + Kafka 客户端 + MySQL + 压测脚本 + 一键复现）在：

https://github.com/zhoubiao188/volc-kafka-order-peak

```bash
# 1. 起 MySQL(3307) 和本地 Kafka(19092)
bash scripts/start-db.sh && bash scripts/start-kafka.sh
# 2. 建 topic(3 分区) + 清表
bash scripts/reset.sh 3
# 3. 起 risk / api / consumer
bash scripts/start.sh
# 4. 一把跑完全部实验（约 15 分钟）
bash bench/bench.sh
```

每个实验都是「改一个变量、重跑一遍」，脚本里都留了开关：`--acks` / `--idempotent` / `--commit` / `--batch` / `--threads` / `--risk-mode`。想验证第七节的丢单，把 `--commit=before` 加上再 `kill -9` 就行。

最后一句：**削峰的本质是把「请求的并发」转换成「处理的并发」**。队列只是缓冲区，真正的吞吐来自你下游有多少并行度——分区数、消费线程、批量大小、下游能不能批量。这四个数不解决，队列只会把雪崩的时间点往后推 45 秒。
