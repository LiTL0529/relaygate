package io.relaygate.loadgen;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * Closed-loop load generator for streaming chat completions.
 * <p>
 * Each of {@code concurrency} virtual threads sends a request, reads the SSE stream to the end, records
 * time-to-first-token (first {@code data:} frame carrying content) and total latency, then immediately sends the
 * next one. Generic HTTP tools (wrk, ab, k6 http) only see the response as a whole, so they cannot measure TTFT
 * or hold thousands of long-lived streams cheaply.
 *
 * <pre>
 * java -jar relaygate-loadgen.jar --url http://host:8080/v1/chat/completions --key sk-relaygate-demo \
 *      --model mock-chat --concurrency 2000 --duration 60s --rampup 10s
 * </pre>
 */
public final class LoadGen {

    public static void main(String[] args) throws Exception {
        Map<String, String> a = parse(args);
        if (a.containsKey("help")) {
            System.out.println("""
                    options:
                      --url          endpoint (default http://localhost:8080/v1/chat/completions)
                      --key          bearer API key (default sk-relaygate-demo)
                      --model        model alias (default mock-chat)
                      --concurrency  concurrent streams (default 100)
                      --duration     test length, e.g. 60s / 5m (default 30s)
                      --rampup       spread worker start over this time (default 5s)
                      --stream       true|false (default true)
                      --max-tokens   max_tokens per request (default 100)
                      --prompt       user prompt (default a fixed sentence)
                      --temperature  sampling temperature (default 0.7, so the cache does not kick in)
                      --out          write a JSON summary to this file
                    """);
            return;
        }
        Config cfg = new Config(
                a.getOrDefault("url", "http://localhost:8080/v1/chat/completions"),
                a.getOrDefault("key", "sk-relaygate-demo"),
                a.getOrDefault("model", "mock-chat"),
                Integer.parseInt(a.getOrDefault("concurrency", "100")),
                duration(a.getOrDefault("duration", "30s")),
                duration(a.getOrDefault("rampup", "5s")),
                Boolean.parseBoolean(a.getOrDefault("stream", "true")),
                Integer.parseInt(a.getOrDefault("max-tokens", "100")),
                a.getOrDefault("prompt", "用三句话解释一下什么是 LLM 网关，以及它为什么需要做 token 级限流。"),
                Double.parseDouble(a.getOrDefault("temperature", "0.7")),
                a.get("out"));
        new LoadGen(cfg).run();
    }

    record Config(String url, String key, String model, int concurrency, Duration duration, Duration rampup,
                  boolean stream, int maxTokens, String prompt, double temperature, String out) {
    }

    private final Config cfg;
    private final HttpClient client;
    private final Stats stats = new Stats();
    private final AtomicInteger active = new AtomicInteger();

    LoadGen(Config cfg) {
        this.cfg = cfg;
        this.client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .build();
    }

    void run() throws Exception {
        String body = """
                {"model":%s,"stream":%s,"max_tokens":%d,"temperature":%s,%s"messages":[{"role":"user","content":%s}]}"""
                .formatted(quote(cfg.model()), cfg.stream(), cfg.maxTokens(), cfg.temperature(),
                        cfg.stream() ? "\"stream_options\":{\"include_usage\":true}," : "", quote(cfg.prompt()));
        HttpRequest request = HttpRequest.newBuilder(URI.create(cfg.url()))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + cfg.key())
                .timeout(Duration.ofMinutes(5))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();

        System.out.printf(Locale.ROOT, "target=%s model=%s concurrency=%d duration=%s stream=%s%n",
                cfg.url(), cfg.model(), cfg.concurrency(), cfg.duration(), cfg.stream());
        long start = System.nanoTime();
        long deadline = start + cfg.rampup().toNanos() + cfg.duration().toNanos();
        long measureFrom = start + cfg.rampup().toNanos();

        Thread reporter = Thread.ofPlatform().daemon().start(() -> report(start));
        try (ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < cfg.concurrency(); i++) {
                long delayNanos = cfg.concurrency() <= 1 ? 0 : cfg.rampup().toNanos() * i / cfg.concurrency();
                workers.submit(() -> worker(request, start + delayNanos, deadline, measureFrom));
            }
            workers.shutdown();
            workers.awaitTermination(cfg.duration().toSeconds() + cfg.rampup().toSeconds() + 600, TimeUnit.SECONDS);
        }
        reporter.interrupt();
        double seconds = cfg.duration().toNanos() / 1e9;
        String summary = stats.summary(seconds, cfg);
        System.out.println(summary);
        if (cfg.out() != null) Files.writeString(Path.of(cfg.out()), stats.json(seconds, cfg));
    }

    private void worker(HttpRequest request, long startAt, long deadline, long measureFrom) {
        sleepUntil(startAt);
        while (System.nanoTime() < deadline) {
            long t0 = System.nanoTime();
            boolean measure = t0 >= measureFrom;
            active.incrementAndGet();
            try {
                HttpResponse<InputStream> resp = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
                if (resp.statusCode() != 200) {
                    try (InputStream in = resp.body()) {
                        in.readAllBytes();
                    }
                    if (measure) stats.error("http_" + resp.statusCode());
                    if (resp.statusCode() == 429) sleepUntil(System.nanoTime() + 200_000_000L);
                    continue;
                }
                long ttft = -1;
                int chunks = 0;
                boolean done = !cfg.stream();
                try (BufferedReader r = new BufferedReader(new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = r.readLine()) != null) {
                        if (!cfg.stream()) {
                            continue;
                        }
                        if (!line.startsWith("data:")) continue;
                        String data = line.substring(5).trim();
                        if (data.equals("[DONE]")) {
                            done = true;
                            break;
                        }
                        if (data.contains("\"error\"")) break;
                        if (ttft < 0 && data.contains("\"content\":\"") && !data.contains("\"content\":\"\"")) {
                            ttft = System.nanoTime() - t0;
                        }
                        chunks++;
                    }
                }
                long total = System.nanoTime() - t0;
                if (!measure) continue;
                if (!done) {
                    stats.error("incomplete_stream");
                    continue;
                }
                stats.ok(cfg.stream() ? (ttft < 0 ? total : ttft) : total, total, chunks);
            } catch (IOException e) {
                if (measure) stats.error(e.getClass().getSimpleName());
                sleepUntil(System.nanoTime() + 100_000_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                active.decrementAndGet();
            }
        }
    }

    private void report(long start) {
        long lastOk = 0;
        long lastChunks = 0;
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(5000);
            } catch (InterruptedException e) {
                return;
            }
            long ok = stats.ok.sum();
            long chunks = stats.chunks.sum();
            System.out.printf(Locale.ROOT, "[%4ds] active=%d ok/s=%.1f chunks/s=%.0f errors=%d%n",
                    (System.nanoTime() - start) / 1_000_000_000L, active.get(),
                    (ok - lastOk) / 5.0, (chunks - lastChunks) / 5.0, stats.errors.sum());
            lastOk = ok;
            lastChunks = chunks;
        }
    }

    // ------------------------------------------------------------------ stats

    static final class Stats {
        final LongAdder ok = new LongAdder();
        final LongAdder errors = new LongAdder();
        final LongAdder chunks = new LongAdder();
        private final Map<String, LongAdder> errorKinds = new HashMap<>();
        private final LongList ttft = new LongList();
        private final LongList latency = new LongList();

        void ok(long ttftNanos, long totalNanos, int chunkCount) {
            ok.increment();
            chunks.add(chunkCount);
            synchronized (this) {
                ttft.add(ttftNanos);
                latency.add(totalNanos);
            }
        }

        synchronized void error(String kind) {
            errors.increment();
            errorKinds.computeIfAbsent(kind, k -> new LongAdder()).increment();
        }

        synchronized String summary(double seconds, Config cfg) {
            long[] t = ttft.sorted();
            long[] l = latency.sorted();
            StringBuilder sb = new StringBuilder();
            sb.append("\n================ summary ================\n");
            sb.append(String.format(Locale.ROOT, "requests ok      : %d (%.1f req/s)%n", ok.sum(), ok.sum() / seconds));
            sb.append(String.format(Locale.ROOT, "errors           : %d %s%n", errors.sum(), errorKinds));
            sb.append(String.format(Locale.ROOT, "chunks/s         : %.0f%n", chunks.sum() / seconds));
            sb.append(String.format(Locale.ROOT, "%s p50/p90/p99/max (ms): %s%n", cfg.stream() ? "TTFT   " : "latency", pct(t)));
            sb.append(String.format(Locale.ROOT, "total  p50/p90/p99/max (ms): %s%n", pct(l)));
            return sb.toString();
        }

        synchronized String json(double seconds, Config cfg) {
            long[] t = ttft.sorted();
            long[] l = latency.sorted();
            return String.format(Locale.ROOT,
                    "{\"concurrency\":%d,\"durationSec\":%.0f,\"stream\":%s,\"ok\":%d,\"errors\":%d,\"rps\":%.2f,\"chunksPerSec\":%.1f," +
                            "\"ttftMs\":{\"p50\":%.1f,\"p90\":%.1f,\"p99\":%.1f,\"max\":%.1f}," +
                            "\"totalMs\":{\"p50\":%.1f,\"p90\":%.1f,\"p99\":%.1f,\"max\":%.1f}}%n",
                    cfg.concurrency(), seconds, cfg.stream(), ok.sum(), errors.sum(), ok.sum() / seconds, chunks.sum() / seconds,
                    ms(p(t, .5)), ms(p(t, .9)), ms(p(t, .99)), ms(p(t, 1)),
                    ms(p(l, .5)), ms(p(l, .9)), ms(p(l, .99)), ms(p(l, 1)));
        }

        private static String pct(long[] v) {
            return String.format(Locale.ROOT, "%.1f / %.1f / %.1f / %.1f", ms(p(v, .5)), ms(p(v, .9)), ms(p(v, .99)), ms(p(v, 1)));
        }

        private static long p(long[] sorted, double q) {
            if (sorted.length == 0) return 0;
            int i = (int) Math.ceil(q * sorted.length) - 1;
            return sorted[Math.max(0, Math.min(sorted.length - 1, i))];
        }

        private static double ms(long nanos) {
            return nanos / 1e6;
        }
    }

    /** Growable primitive long array: millions of samples without boxing. */
    static final class LongList {
        private long[] a = new long[1 << 16];
        private int n;

        void add(long v) {
            if (n == a.length) a = java.util.Arrays.copyOf(a, n * 2);
            a[n++] = v;
        }

        long[] sorted() {
            long[] c = java.util.Arrays.copyOf(a, n);
            java.util.Arrays.sort(c);
            return c;
        }
    }

    // ------------------------------------------------------------------ utils

    private static void sleepUntil(long nanoTime) {
        long wait = nanoTime - System.nanoTime();
        if (wait <= 0) return;
        try {
            Thread.sleep(Duration.ofNanos(wait));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static Duration duration(String s) {
        s = s.trim().toLowerCase(Locale.ROOT);
        if (s.endsWith("ms")) return Duration.ofMillis(Long.parseLong(s.substring(0, s.length() - 2)));
        if (s.endsWith("s")) return Duration.ofSeconds(Long.parseLong(s.substring(0, s.length() - 1)));
        if (s.endsWith("m")) return Duration.ofMinutes(Long.parseLong(s.substring(0, s.length() - 1)));
        return Duration.ofSeconds(Long.parseLong(s));
    }

    static Map<String, String> parse(String[] args) {
        Map<String, String> m = new HashMap<>();
        List<String> list = new ArrayList<>(List.of(args));
        for (int i = 0; i < list.size(); i++) {
            String arg = list.get(i);
            if (!arg.startsWith("--")) continue;
            String k = arg.substring(2);
            int eq = k.indexOf('=');
            if (eq > 0) {
                m.put(k.substring(0, eq), k.substring(eq + 1));
            } else if (i + 1 < list.size() && !list.get(i + 1).startsWith("--")) {
                m.put(k, list.get(++i));
            } else {
                m.put(k, "true");
            }
        }
        return m;
    }

    static String quote(String s) {
        StringBuilder sb = new StringBuilder("\"");
        for (char c : s.toCharArray()) {
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> sb.append(c);
            }
        }
        return sb.append('"').toString();
    }
}
