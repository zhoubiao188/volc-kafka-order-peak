package com.example.volckafka;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * 风控 mock。真实三方风控一笔 30~80ms，这里统一按 800ms 记账，是为了把「同步链路里串了一个
 * 慢 RPC」这件事放大到肉眼可见：单笔 800ms，批量接口一批 800ms（一次 RPC 校验一批）。
 */
public final class RiskServer {

    private final int port;
    private final long singleMs;
    private final long batchMs;
    private final Map<String, AtomicLong> stats = new LinkedHashMap<>();
    private final Map<String, LongAdder> lat = new LinkedHashMap<>();

    public RiskServer(Map<String, String> opt) {
        this.port = Integer.parseInt(opt.getOrDefault("port", "18096"));
        this.singleMs = Long.parseLong(opt.getOrDefault("single-ms", "800"));
        this.batchMs = Long.parseLong(opt.getOrDefault("batch-ms", "800"));
    }

    public void start() throws IOException {
        HttpServer s = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 512);
        ExecutorService pool = Executors.newFixedThreadPool(Integer.parseInt(System.getProperty("risk.threads", "256")));
        s.setExecutor(pool);
        for (String k : new String[]{"single", "batch", "calls"}) {
            stats.put(k, new AtomicLong());
            lat.put(k, new LongAdder());
        }
        s.createContext("/risk", ex -> handle(ex, false));
        s.createContext("/risk/batch", ex -> handle(ex, true));
        s.createContext("/admin/metrics", ex -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("singleCalls", stats.get("single").get());
            m.put("batchCalls", stats.get("batch").get());
            m.put("ordersChecked", stats.get("calls").get());
            write(ex, 200, Json.g.toJson(m));
        });
        s.createContext("/health", ex -> write(ex, 200, "{\"status\":\"UP\"}"));
        s.start();
        System.out.println("[risk] listening on " + port + " single=" + singleMs + "ms batch=" + batchMs + "ms");
    }

    private void handle(HttpExchange ex, boolean batch) throws IOException {
        long sleep = batch ? batchMs : singleMs;
        int n = 1;
        String q = ex.getRequestURI().getQuery();
        if (q != null) {
            for (String kv : q.split("&")) {
                if (kv.startsWith("n=")) {
                    n = Math.max(1, Integer.parseInt(kv.substring(2)));
                }
            }
        }
        stats.get(batch ? "batch" : "single").incrementAndGet();
        stats.get("calls").addAndGet(n);
        long t0 = System.nanoTime();
        try {
            Thread.sleep(sleep);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        lat.get(batch ? "batch" : "single").add(System.nanoTime() - t0);
        write(ex, 200, "{\"pass\":true,\"n\":" + n + "}");
    }

    static void write(HttpExchange ex, int code, String body) throws IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(code, b.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(b);
        }
    }
}
