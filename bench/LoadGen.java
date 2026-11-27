import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * 零依赖压测器（每个请求一个唯一 userId，才能真实扣到不同的库存桶）。
 *
 * java bench/LoadGen.java --host=http://127.0.0.1:18095 \
 *      --path='/api/seckill/async?userId=%d' --threads=100 --seconds=10
 */
public class LoadGen {

    public static void main(String[] args) throws Exception {
        String host = "http://127.0.0.1:18095";
        String path = "/api/seckill/async?userId=%d";
        int threads = 50;
        int seconds = 10;
        long base = 1_000_000L;
        long timeoutMs = 60_000;

        for (String a : args) {
            int i = a.indexOf('=');
            if (i < 0) {
                continue;
            }
            String k = a.substring(0, i);
            String v = a.substring(i + 1);
            switch (k) {
                case "--host" -> host = v;
                case "--path" -> path = v;
                case "--threads" -> threads = Integer.parseInt(v);
                case "--seconds" -> seconds = Integer.parseInt(v);
                case "--base" -> base = Long.parseLong(v);
                case "--timeout" -> timeoutMs = Long.parseLong(v);
                default -> {
                }
            }
        }

        final String hp = host;
        final String pp = path;
        final long tmo = timeoutMs;
        final long endAt = System.currentTimeMillis() + seconds * 1000L;
        final AtomicLong seq = new AtomicLong(base);
        final LongAdder ok = new LongAdder();
        final LongAdder fail = new LongAdder();
        final Map<Integer, LongAdder> codes = new java.util.concurrent.ConcurrentHashMap<>();
        final List<Long> lat = java.util.Collections.synchronizedList(new ArrayList<>());
        final AtomicLong bytes = new AtomicLong();
        final CountDownLatch start = new CountDownLatch(1);
        final CountDownLatch done = new CountDownLatch(threads);

        for (int t = 0; t < threads; t++) {
            new Thread(() -> {
                try {
                    start.await();
                    while (System.currentTimeMillis() < endAt) {
                        long id = seq.incrementAndGet();
                        String url = hp + String.format(pp, id);
                        long t0 = System.nanoTime();
                        try {
                            HttpURLConnection c = (HttpURLConnection) new URL(url).openConnection();
                            c.setConnectTimeout((int) tmo);
                            c.setReadTimeout((int) tmo);
                            c.setRequestMethod("POST");
                            c.setDoOutput(true);
                            c.getOutputStream().close();
                            int code = c.getResponseCode();
                            InputStream is = code < 400 ? c.getInputStream() : c.getErrorStream();
                            int n = 0;
                            if (is != null) {
                                byte[] buf = new byte[512];
                                int r;
                                while ((r = is.read(buf)) > 0) {
                                    n += r;
                                }
                                is.close();
                            }
                            bytes.addAndGet(n);
                            codes.computeIfAbsent(code, k -> new LongAdder()).increment();
                            if (code == 200) {
                                ok.increment();
                            } else {
                                fail.increment();
                            }
                            lat.add((System.nanoTime() - t0) / 1_000_000);
                        } catch (Exception e) {
                            fail.increment();
                            codes.computeIfAbsent(-1, k -> new LongAdder()).increment();
                            lat.add((System.nanoTime() - t0) / 1_000_000);
                        }
                    }
                } catch (InterruptedException ignored) {
                } finally {
                    done.countDown();
                }
            }).start();
        }

        long t0 = System.currentTimeMillis();
        start.countDown();
        done.await();
        long elapsed = Math.max(1, System.currentTimeMillis() - t0);

        long[] arr;
        synchronized (lat) {
            arr = lat.stream().mapToLong(Long::longValue).toArray();
        }
        Arrays.sort(arr);
        long total = ok.sum() + fail.sum();
        System.out.printf("threads=%d elapsed=%dms total=%d ok=%d fail=%d qps=%.0f%n",
                threads, elapsed, total, ok.sum(), fail.sum(), ok.sum() * 1000.0 / elapsed);
        if (arr.length > 0) {
            System.out.printf("latency(ms) p50=%d p90=%d p95=%d p99=%d max=%d%n",
                    q(arr, 0.50), q(arr, 0.90), q(arr, 0.95), q(arr, 0.99), arr[arr.length - 1]);
        }
        Map<Integer, LongAdder> sorted = new TreeMap<>(codes);
        StringBuilder sb = new StringBuilder("codes: ");
        sorted.forEach((k, v) -> sb.append(k).append('=').append(v.sum()).append(' '));
        System.out.println(sb);
        System.out.printf("respBytes=%d%n", bytes.get());
    }

    static long q(long[] a, double p) {
        int i = (int) Math.min(a.length - 1L, Math.round(a.length * p) - 1);
        return a[Math.max(0, i)];
    }
}
