package com.example.volckafka;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * 订单落库消费者。
 *
 * 可调开关（都是文章里要对比的实验变量）：
 *   --threads=3      消费线程数（= 分区数才有意义）
 *   --batch=500      max.poll.records
 *   --commit=after   after=先处理再提交（正确） / before=先提交再处理（会丢单）
 *   --idempotent=true 落库前批量查已存在订单号，跳过重复
 */
public final class OrderConsumer {

    private final int threads;
    private final int batch;
    private final int port;
    private final boolean commitBefore;
    private final boolean idempotent;
    private final int maxPollMs;
    private final String riskBase;
    private final boolean riskPerOrder;
    private final String group;

    private volatile boolean running = true;
    private final List<KafkaConsumer<String, String>> consumers = Collections.synchronizedList(new ArrayList<>());
    private final CountDownLatch done = new CountDownLatch(1);

    final AtomicLong consumed = new AtomicLong();
    final AtomicLong dupSkipped = new AtomicLong();
    final AtomicLong batches = new AtomicLong();
    final AtomicLong failed = new AtomicLong();
    final AtomicLong rebalances = new AtomicLong();
    final LongAdder e2eMs = new LongAdder();
    final LongAdder batchMs = new LongAdder();
    final LongAdder riskMs = new LongAdder();

    public OrderConsumer(Map<String, String> opt) {
        this.threads = Integer.parseInt(opt.getOrDefault("threads", "3"));
        this.batch = Integer.parseInt(opt.getOrDefault("batch", "500"));
        this.port = Integer.parseInt(opt.getOrDefault("port", "18097"));
        this.commitBefore = "before".equalsIgnoreCase(opt.getOrDefault("commit", "after"));
        this.idempotent = Boolean.parseBoolean(opt.getOrDefault("idempotent", "true"));
        this.maxPollMs = Integer.parseInt(opt.getOrDefault("max-poll-ms", "300000"));
        this.riskBase = opt.getOrDefault("risk", "http://127.0.0.1:18096");
        this.riskPerOrder = "per-order".equalsIgnoreCase(opt.getOrDefault("risk-mode", "batch"));
        this.group = opt.getOrDefault("group", "order-consumer");
    }

    public void run() throws Exception {
        Db.init(Integer.parseInt(System.getProperty("db.pool", "20")));
        startMetrics();
        List<Thread> ts = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            final int idx = i;
            Thread t = new Thread(() -> loop(idx), "worker-" + idx);
            t.start();
            ts.add(t);
        }
        System.out.printf("[consumer] threads=%d batch=%d commit=%s idempotent=%s maxPollMs=%d%n",
                threads, batch, commitBefore ? "before" : "after", idempotent, maxPollMs);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running = false;
            synchronized (consumers) {
                consumers.forEach(KafkaConsumer::wakeup);
            }
        }));
        Thread.sleep(Long.MAX_VALUE);
    }

    private Properties props(int idx) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Db.bootstrap());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(batch));
        p.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, String.valueOf(maxPollMs));
        p.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "30000");
        p.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "3000");
        p.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, String.valueOf(64 * 1024));
        p.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "200");
        p.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, String.valueOf(4 * 1024 * 1024));
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, "seckill-consumer-" + idx);
        return p;
    }

    private void loop(int idx) {
        KafkaConsumer<String, String> c = new KafkaConsumer<>(props(idx));
        consumers.add(c);
        c.subscribe(List.of(Db.TOPIC), new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                if (!partitions.isEmpty()) {
                    rebalances.incrementAndGet();
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            }
        });
        while (running) {
            try {
                ConsumerRecords<String, String> recs = c.poll(Duration.ofMillis(300));
                if (recs.isEmpty()) {
                    continue;
                }
                if (commitBefore) {
                    // 坑：位点先提交，进程一挂这批消息就永远丢了
                    c.commitSync();
                }
                process(recs);
                if (!commitBefore) {
                    c.commitSync();
                }
            } catch (org.apache.kafka.common.errors.WakeupException e) {
                break;
            } catch (Exception e) {
                failed.incrementAndGet();
                System.err.println("[consumer] " + e.getClass().getSimpleName() + ": " + e.getMessage());
                try {
                    Thread.sleep(100);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        try {
            c.close();
        } catch (Exception ignored) {
        }
        done.countDown();
    }

    private static final class Ev {
        String orderNo;
        long userId;
        long skuId;
        String amount;
        long ts;
    }

    private void process(ConsumerRecords<String, String> recs) throws Exception {
        long t0 = System.nanoTime();
        List<Ev> evs = new ArrayList<>(recs.count());
        for (ConsumerRecord<String, String> r : recs) {
            JsonObject o = JsonParser.parseString(r.value()).getAsJsonObject();
            Ev e = new Ev();
            e.orderNo = o.get("orderNo").getAsString();
            e.userId = o.get("userId").getAsLong();
            e.skuId = o.get("skuId").getAsLong();
            e.amount = o.get("amount").getAsString();
            e.ts = o.get("ts").getAsLong();
            evs.add(e);
        }

        // 1) 风控：一批一次 RPC。真实三方单笔 30~80ms，这里 mock 一批 800ms，
        //    等价 1.6ms/单，比同步链路每单一次 800ms 便宜两个数量级。
        long r0 = System.nanoTime();
        if (riskPerOrder) {
            // 坑：for 循环里逐单调 RPC，批量的意义被彻底吃掉
            for (int i = 0; i < evs.size(); i++) {
                riskBatch(1);
            }
        } else {
            riskBatch(evs.size());
        }
        riskMs.add(System.nanoTime() - r0);

        try (Connection c = Db.get()) {
            c.setAutoCommit(false);
            try {
                Set<String> existing = idempotent ? existingOrders(c, evs) : Collections.emptySet();
                if (idempotent) {
                    dupSkipped.addAndGet(existing.size());
                }

                List<Ev> fresh = new ArrayList<>(evs.size());
                for (Ev e : evs) {
                    if (!existing.contains(e.orderNo)) {
                        fresh.add(e);
                    }
                }

                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT IGNORE INTO t_order(order_no,user_id,sku_id,amount,status,created_at) VALUES(?,?,?,?,?,NOW(3))")) {
                    for (Ev e : fresh) {
                        ps.setString(1, e.orderNo);
                        ps.setLong(2, e.userId);
                        ps.setLong(3, e.skuId);
                        ps.setString(4, e.amount);
                        ps.setString(5, "PAID");
                        ps.addBatch();
                    }
                    if (!fresh.isEmpty()) {
                        ps.executeBatch();
                    }
                }
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT IGNORE INTO t_order_item(order_no,sku_id,qty) VALUES(?,?,1)")) {
                    for (Ev e : fresh) {
                        ps.setString(1, e.orderNo);
                        ps.setLong(2, e.skuId);
                        ps.addBatch();
                    }
                    if (!fresh.isEmpty()) {
                        ps.executeBatch();
                    }
                }
                if (!idempotent) {
                    // 坑：无幂等，重放/重复消费 = 真的多发一张券
                    try (PreparedStatement ps = c.prepareStatement(
                            "INSERT INTO t_coupon_log(order_no,user_id,amount) VALUES(?,?,?)")) {
                        for (Ev e : evs) {
                            ps.setString(1, e.orderNo);
                            ps.setLong(2, e.userId);
                            ps.setString(3, "10.00");
                            ps.addBatch();
                        }
                        ps.executeBatch();
                    }
                } else {
                    try (PreparedStatement ps = c.prepareStatement(
                            "INSERT INTO t_coupon_log(order_no,user_id,amount) VALUES(?,?,?)")) {
                        for (Ev e : fresh) {
                            ps.setString(1, e.orderNo);
                            ps.setLong(2, e.userId);
                            ps.setString(3, "10.00");
                            ps.addBatch();
                        }
                        if (!fresh.isEmpty()) {
                            ps.executeBatch();
                        }
                    }
                }
                c.commit();
            } catch (Exception e) {
                c.rollback();
                throw e;
            }
        }

        long now = System.currentTimeMillis();
        long sum = 0;
        for (Ev e : evs) {
            sum += now - e.ts;
        }
        e2eMs.add(sum);
        consumed.addAndGet(evs.size());
        batches.incrementAndGet();
        batchMs.add(System.nanoTime() - t0);
    }

    private Set<String> existingOrders(Connection c, List<Ev> evs) throws Exception {
        Set<String> out = new HashSet<>();
        StringBuilder sb = new StringBuilder("SELECT order_no FROM t_order WHERE order_no IN (");
        for (int i = 0; i < evs.size(); i++) {
            sb.append(i == 0 ? "?" : ",?");
        }
        sb.append(')');
        try (PreparedStatement ps = c.prepareStatement(sb.toString())) {
            for (int i = 0; i < evs.size(); i++) {
                ps.setString(i + 1, evs.get(i).orderNo);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(rs.getString(1));
                }
            }
        }
        return out;
    }

    private void riskBatch(int n) {
        try {
            HttpURLConnection conn = (HttpURLConnection) new URL(riskBase + "/risk/batch?n=" + n).openConnection();
            conn.setConnectTimeout(2000);
            conn.setReadTimeout(10000);
            try (BufferedReader r = new BufferedReader(new InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8))) {
                r.readLine();
            }
        } catch (Exception e) {
            throw new IllegalStateException("risk down", e);
        }
    }

    private void startMetrics() throws Exception {
        HttpServer s = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 128);
        s.setExecutor(java.util.concurrent.Executors.newFixedThreadPool(4));
        s.createContext("/admin/metrics", ex -> {
            long n = consumed.get();
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("consumed", n);
            m.put("batches", batches.get());
            m.put("dupSkipped", dupSkipped.get());
            m.put("failed", failed.get());
            m.put("rebalances", rebalances.get());
            m.put("avgBatchMs", batches.get() == 0 ? 0 : ApiServer.round(batchMs.sum() / 1e6 / batches.get()));
            m.put("avgRiskMs", batches.get() == 0 ? 0 : ApiServer.round(riskMs.sum() / 1e6 / batches.get()));
            m.put("avgE2eMs", n == 0 ? 0 : ApiServer.round(e2eMs.sum() * 1.0 / n));
            RiskServer.write(ex, 200, Json.g.toJson(m));
        });
        s.createContext("/health", ex -> RiskServer.write(ex, 200, "{\"status\":\"UP\"}"));
        s.start();
    }
}
