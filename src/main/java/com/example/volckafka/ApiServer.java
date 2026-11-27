package com.example.volckafka;

import com.google.gson.JsonObject;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * 秒杀下单接口。两条链路：
 *   /api/seckill/sync   同步：风控 RPC -> 一个事务里 5 条 SQL -> 返回
 *   /api/seckill/async  异步：扣库存(1 条 SQL) -> 投 Kafka -> 立刻返回 QUEUED
 */
public final class ApiServer {

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyyMMddHHmmssSSS");

    private final int port;
    private final int poolSize;
    private final String acks;
    private final boolean idempotentProducer;
    private final String riskUrl;
    private final boolean syncEnabled;
    private final long maxBlockMs;
    private final AtomicLong seq = new AtomicLong();

    final AtomicLong accepted = new AtomicLong();
    final AtomicLong syncOk = new AtomicLong();
    final AtomicLong soldOut = new AtomicLong();
    final AtomicLong errors = new AtomicLong();
    final AtomicLong produceErr = new AtomicLong();
    final LongAdder produceUs = new LongAdder();
    final LongAdder asyncMs = new LongAdder();
    final LongAdder syncMs = new LongAdder();

    private KafkaProducer<String, String> producer;

    public ApiServer(Map<String, String> opt) {
        this.port = Integer.parseInt(opt.getOrDefault("port", "18095"));
        this.poolSize = Integer.parseInt(opt.getOrDefault("pool", "20"));
        this.acks = opt.getOrDefault("acks", "all");
        this.idempotentProducer = Boolean.parseBoolean(opt.getOrDefault("idempotent", "true"));
        this.riskUrl = opt.getOrDefault("risk", "http://127.0.0.1:18096");
        this.syncEnabled = Boolean.parseBoolean(opt.getOrDefault("sync", "true"));
        this.maxBlockMs = Long.parseLong(opt.getOrDefault("max-block-ms", "60000"));
    }

    public void start() throws Exception {
        Db.init(poolSize);
        if (!"off".equals(acks)) {
            producer = newProducer();
        }
        int threads = Integer.parseInt(System.getProperty("api.threads", "220"));
        HttpServer s = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 1024);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        s.setExecutor(pool);
        s.createContext("/", this::dispatch);
        s.start();
        System.out.printf("[api] listening on %d pool=%d acks=%s idempotentProducer=%s%n",
                port, poolSize, acks, idempotentProducer);
    }

    private KafkaProducer<String, String> newProducer() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Db.bootstrap());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, acks);
        boolean idem = idempotentProducer && "all".equals(acks);
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, String.valueOf(idem));
        if (!"all".equals(acks)) {
            // 关掉重试，模拟「为了追求低延迟把可靠性砍掉」的常见写法
            p.put(ProducerConfig.RETRIES_CONFIG, String.valueOf(Integer.parseInt(
                    System.getProperty("producer.retries", "0"))));
        }
        p.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, "32768");
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, idem ? "5" : "10");
        // 默认 60s：broker 抖一下，send() 就在这里把接口线程全堵死
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, String.valueOf(maxBlockMs));
        return new KafkaProducer<>(p);
    }

    // ---------------------------------------------------------------- 路由

    private void dispatch(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        try {
            if (path.equals("/health")) {
                RiskServer.write(ex, 200, "{\"status\":\"UP\"}");
                return;
            }
            if (path.equals("/admin/metrics")) {
                RiskServer.write(ex, 200, Json.g.toJson(metrics()));
                return;
            }
            if (path.equals("/admin/stock")) {
                RiskServer.write(ex, 200, Json.g.toJson(stock()));
                return;
            }
            if (path.equals("/api/seckill/sync")) {
                if (!syncEnabled) {
                    RiskServer.write(ex, 404, "{\"error\":\"sync disabled\"}");
                    return;
                }
                sync(ex);
                return;
            }
            if (path.equals("/api/seckill/async")) {
                async(ex);
                return;
            }
            if (path.startsWith("/api/order/")) {
                orderStatus(ex, path.substring("/api/order/".length()));
                return;
            }
            RiskServer.write(ex, 404, "{\"error\":\"not found\"}");
        } catch (Exception e) {
            errors.incrementAndGet();
            RiskServer.write(ex, 500, "{\"error\":\"" + e.getClass().getSimpleName() + ":"
                    + String.valueOf(e.getMessage()).replace('"', '\'') + "\"}");
        }
    }

    private static long param(HttpExchange ex, String name, long def) {
        String q = ex.getRequestURI().getQuery();
        if (q == null) {
            return def;
        }
        for (String kv : q.split("&")) {
            if (kv.startsWith(name + "=")) {
                return Long.parseLong(kv.substring(name.length() + 1));
            }
        }
        return def;
    }

    // ---------------------------------------------------------------- 同步链路

    private void sync(HttpExchange ex) throws Exception {
        long userId = param(ex, "userId", System.nanoTime() % 1_000_000);
        long skuId = param(ex, "skuId", Long.parseLong(Db.SKU));
        long t0 = System.nanoTime();

        if (!risk(userId)) {
            RiskServer.write(ex, 200, "{\"status\":\"RISK_REJECT\"}");
            return;
        }

        String orderNo = "SO" + LocalDateTime.now().format(TS) + String.format("%05d", seq.incrementAndGet() % 100000);
        int bucket = (int) (userId % Db.BUCKETS);
        try (Connection c = Db.get()) {
            c.setAutoCommit(false);
            try {
                // 1) 扣库存：bucket 分桶 + 条件更新，防超卖
                if (deduct(c, skuId, bucket) == 0) {
                    c.rollback();
                    soldOut.incrementAndGet();
                    RiskServer.write(ex, 200, "{\"status\":\"SOLD_OUT\"}");
                    return;
                }
                // 2) 写订单
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO t_order(order_no,user_id,sku_id,amount,status,created_at) VALUES(?,?,?,?,?,NOW(3))")) {
                    ps.setString(1, orderNo);
                    ps.setLong(2, userId);
                    ps.setLong(3, skuId);
                    ps.setString(4, Db.AMOUNT);
                    ps.setString(5, "CREATED");
                    ps.executeUpdate();
                }
                // 3) 写明细
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO t_order_item(order_no,sku_id,qty) VALUES(?,?,1)")) {
                    ps.setString(1, orderNo);
                    ps.setLong(2, skuId);
                    ps.executeUpdate();
                }
                // 4) 发券（生产上是一次 RPC，这里落一张无唯一键的流水表）
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO t_coupon_log(order_no,user_id,amount) VALUES(?,?,?)")) {
                    ps.setString(1, orderNo);
                    ps.setLong(2, userId);
                    ps.setString(3, "10.00");
                    ps.executeUpdate();
                }
                // 5) 回写订单状态
                try (PreparedStatement ps = c.prepareStatement(
                        "UPDATE t_order SET status='PAID' WHERE order_no=?")) {
                    ps.setString(1, orderNo);
                    ps.executeUpdate();
                }
                c.commit();
            } catch (Exception e) {
                c.rollback();
                throw e;
            }
        }
        syncOk.incrementAndGet();
        syncMs.add(System.nanoTime() - t0);
        RiskServer.write(ex, 200, "{\"status\":\"PAID\",\"orderNo\":\"" + orderNo + "\",\"latencyMs\":"
                + (System.nanoTime() - t0) / 1_000_000 + "}");
    }

    // ---------------------------------------------------------------- 异步链路

    private void async(HttpExchange ex) throws Exception {
        long userId = param(ex, "userId", System.nanoTime() % 1_000_000);
        long skuId = param(ex, "skuId", Long.parseLong(Db.SKU));
        long t0 = System.nanoTime();

        String orderNo = "SO" + LocalDateTime.now().format(TS) + String.format("%05d", seq.incrementAndGet() % 100000);
        int bucket = (int) (userId % Db.BUCKETS);
        // 只有一条 SQL：把「扣库存」这个必要动作留在同步链路，其余全交给队列
        try (Connection c = Db.get()) {
            c.setAutoCommit(true);
            if (deduct(c, skuId, bucket) == 0) {
                soldOut.incrementAndGet();
                RiskServer.write(ex, 200, "{\"status\":\"SOLD_OUT\"}");
                return;
            }
        }

        JsonObject ev = new JsonObject();
        ev.addProperty("orderNo", orderNo);
        ev.addProperty("userId", userId);
        ev.addProperty("skuId", skuId);
        ev.addProperty("amount", Db.AMOUNT);
        ev.addProperty("ts", System.currentTimeMillis());
        long s0 = System.nanoTime();
        try {
            producer.send(new ProducerRecord<>(Db.TOPIC, String.valueOf(userId), ev.toString()), (md, e) -> {
                if (e != null) {
                    produceErr.incrementAndGet();
                }
            });
        } catch (Exception e) {
            // 快速失败：把库存还回去，告诉调用方重试，而不是堵在这里
            produceErr.incrementAndGet();
            try (Connection c = Db.get();
                 PreparedStatement ps = c.prepareStatement(
                         "UPDATE t_seckill_stock SET sold=sold-1 WHERE sku_id=? AND bucket=? AND sold>0")) {
                ps.setLong(1, skuId);
                ps.setInt(2, bucket);
                ps.executeUpdate();
            }
            RiskServer.write(ex, 503, "{\"status\":\"BUSY\",\"retryable\":true}");
            return;
        }
        produceUs.add(System.nanoTime() - s0);
        accepted.incrementAndGet();
        asyncMs.add(System.nanoTime() - t0);
        RiskServer.write(ex, 200, "{\"status\":\"QUEUED\",\"orderNo\":\"" + orderNo + "\"}");
    }

    private int deduct(Connection c, long skuId, int bucket) throws Exception {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE t_seckill_stock SET sold=sold+1 WHERE sku_id=? AND bucket=? AND sold<total")) {
            ps.setLong(1, skuId);
            ps.setInt(2, bucket);
            return ps.executeUpdate();
        }
    }

    // ---------------------------------------------------------------- 查询

    private void orderStatus(HttpExchange ex, String orderNo) throws Exception {
        try (Connection c = Db.get();
             PreparedStatement ps = c.prepareStatement("SELECT status,created_at FROM t_order WHERE order_no=?")) {
            ps.setString(1, orderNo);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    RiskServer.write(ex, 200, "{\"orderNo\":\"" + orderNo + "\",\"status\":\""
                            + rs.getString(1) + "\"}");
                    return;
                }
            }
        }
        RiskServer.write(ex, 200, "{\"orderNo\":\"" + orderNo + "\",\"status\":\"PENDING\"}");
    }

    private Map<String, Object> metrics() {
        Map<String, Object> m = new LinkedHashMap<>();
        long acc = accepted.get();
        long syn = syncOk.get();
        m.put("accepted", acc);
        m.put("syncOk", syn);
        m.put("soldOut", soldOut.get());
        m.put("errors", errors.get());
        m.put("produceErr", produceErr.get());
        m.put("avgProduceMs", acc == 0 ? 0 : round(produceUs.sum() / 1e6 / acc));
        m.put("avgAsyncMs", acc == 0 ? 0 : round(asyncMs.sum() / 1e6 / acc));
        m.put("avgSyncMs", syn == 0 ? 0 : round(syncMs.sum() / 1e6 / syn));
        return m;
    }

    private Map<String, Object> stock() throws Exception {
        Map<String, Object> m = new LinkedHashMap<>();
        try (Connection c = Db.get();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT SUM(total) t, SUM(sold) s FROM t_seckill_stock WHERE sku_id=?")) {
            ps.setLong(1, Long.parseLong(Db.SKU));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                m.put("total", rs.getInt(1));
                m.put("sold", rs.getInt(2));
            }
        }
        return m;
    }

    static double round(double v) {
        return Math.round(v * 100) / 100.0;
    }

    static boolean risk(long userId) {
        String base = System.getProperty("risk.url", "http://127.0.0.1:18096");
        try {
            HttpURLConnection conn = (HttpURLConnection) new URL(base + "/risk?n=1&userId=" + userId).openConnection();
            conn.setConnectTimeout(2000);
            conn.setReadTimeout(5000);
            conn.setRequestProperty("Connection", "keep-alive");
            try (BufferedReader r = new BufferedReader(new InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8))) {
                String line = r.readLine();
                return line == null || line.contains("\"pass\":true");
            }
        } catch (IOException e) {
            throw new IllegalStateException("risk down: " + e.getMessage(), e);
        }
    }
}
