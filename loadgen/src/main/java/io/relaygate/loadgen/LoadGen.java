package io.relaygate.loadgen;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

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
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

/**
 * Closed-loop load generator for streaming chat completions.
 * <p>
 * Each of {@code concurrency} virtual threads sends a request, parses each SSE JSON frame, and records:
 * <ul>
 *   <li>{@code firstFrame}: first valid SSE JSON chunk (including empty role frames)</li>
 *   <li>{@code ttft}: first non-empty {@code choices[0].delta.content} (never falls back to total latency)</li>
 *   <li>{@code firstToolCall}: first non-empty {@code choices[0].delta.tool_calls}</li>
 *   <li>{@code noContentSamples}: successful streams with no non-empty text content (e.g. pure tool calls)</li>
 *   <li>{@code total}: full end-to-end request latency</li>
 * </ul>
 * Streams with in-stream {@code error} objects, invalid JSON, missing {@code finish_reason}, or missing
 * {@code [DONE]} are counted as errors and excluded from latency percentiles.
 *
 * <pre>
 * java -jar relaygate-loadgen.jar --url http://host:8080/v1/chat/completions --key sk-relaygate-demo \
 *      --model mock-chat --concurrency 2000 --duration 60s --rampup 10s
 * </pre>
 */
public final class LoadGen {
    static final ObjectMapper MAPPER = new ObjectMapper();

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

    record StreamOutcome(boolean ok, String errorKind, long firstFrameNanos, long firstContentNanos,
                         long firstToolCallNanos, int chunks) {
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

    Stats run() throws Exception {
        ObjectNode bodyNode = MAPPER.createObjectNode()
                .put("model", cfg.model())
                .put("stream", cfg.stream())
                .put("max_tokens", cfg.maxTokens())
                .put("temperature", cfg.temperature());
        if (cfg.stream()) {
            bodyNode.putObject("stream_options").put("include_usage", true);
        }
        bodyNode.putArray("messages").addObject()
                .put("role", "user")
                .put("content", cfg.prompt());
        String body = MAPPER.writeValueAsString(bodyNode);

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
        double seconds = Math.max(1e-6, cfg.duration().toNanos() / 1e9);
        String summary = stats.summary(seconds, cfg);
        System.out.println(summary);
        if (cfg.out() != null) Files.writeString(Path.of(cfg.out()), stats.json(seconds, cfg));
        return stats;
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
                if (!cfg.stream()) {
                    String payload;
                    try (InputStream in = resp.body()) {
                        payload = new String(in.readAllBytes(), StandardCharsets.UTF_8);
                    }
                    long total = System.nanoTime() - t0;
                    if (!measure) continue;
                    handleNonStream(payload, total);
                    continue;
                }

                StreamOutcome outcome;
                try (BufferedReader r = new BufferedReader(new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
                    outcome = parseStream(r, t0, System::nanoTime);
                }
                long total = System.nanoTime() - t0;
                if (!measure) continue;
                if (!outcome.ok()) {
                    stats.error(outcome.errorKind());
                    continue;
                }
                stats.okStream(outcome, total);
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

    private void handleNonStream(String payload, long totalNanos) {
        JsonNode root;
        try {
            root = MAPPER.readTree(payload);
        } catch (JsonProcessingException e) {
            stats.error("invalid_json");
            return;
        }
        if (root == null || !root.isObject()) {
            stats.error("invalid_json");
            return;
        }
        if (root.has("error") && !root.get("error").isNull()) {
            stats.error("response_error");
            return;
        }
        JsonNode msg = root.path("choices").path(0).path("message");
        boolean hasContent = msg.path("content").isTextual() && !msg.path("content").asText().isEmpty();
        stats.okNonStream(totalNanos, hasContent);
    }

    /**
     * Parses an OpenAI-compatible SSE stream by JSON fields, draining to EOF so HTTP/1.1 keep-alive connections
     * remain reusable.
     */
    static StreamOutcome parseStream(BufferedReader reader, long startNanos, LongSupplier nanoClock) throws IOException {
        long firstFrame = -1;
        long firstContent = -1;
        long firstToolCall = -1;
        int chunks = 0;
        boolean sawDone = false;
        boolean sawFinishReason = false;
        String errorKind = null;

        String line;
        while ((line = reader.readLine()) != null) {
            if (!line.startsWith("data:")) continue;
            String data = line.substring(5).trim();
            if (data.isEmpty()) continue;

            if (sawDone) {
                if (errorKind == null) errorKind = "trailing_data_after_done";
                continue;
            }
            if ("[DONE]".equals(data)) {
                sawDone = true;
                continue;
            }
            if (errorKind != null) continue;

            JsonNode root;
            try {
                root = MAPPER.readTree(data);
            } catch (JsonProcessingException e) {
                errorKind = "invalid_json";
                continue;
            }
            if (root == null || !root.isObject()) {
                errorKind = "invalid_json";
                continue;
            }
            if (root.has("error") && !root.get("error").isNull()) {
                errorKind = "stream_error";
                continue;
            }

            long elapsed = Math.max(0L, nanoClock.getAsLong() - startNanos);
            if (firstFrame < 0) firstFrame = elapsed;
            chunks++;

            JsonNode choice = root.path("choices").path(0);
            JsonNode delta = choice.path("delta");
            JsonNode content = delta.path("content");
            if (firstContent < 0 && content.isTextual() && !content.asText().isEmpty()) {
                firstContent = elapsed;
            }
            JsonNode toolCalls = delta.path("tool_calls");
            if (firstToolCall < 0 && toolCalls.isArray() && !toolCalls.isEmpty()) {
                firstToolCall = elapsed;
            }
            JsonNode finish = choice.path("finish_reason");
            if (finish.isTextual() && !finish.asText().isBlank()) {
                sawFinishReason = true;
            }
        }

        if (errorKind != null) {
            return new StreamOutcome(false, errorKind, firstFrame, firstContent, firstToolCall, chunks);
        }
        if (!sawDone || !sawFinishReason) {
            return new StreamOutcome(false, "incomplete_stream", firstFrame, firstContent, firstToolCall, chunks);
        }
        return new StreamOutcome(true, null, firstFrame, firstContent, firstToolCall, chunks);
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
        final LongAdder noContent = new LongAdder();
        private final Map<String, LongAdder> errorKinds = new HashMap<>();
        private final LongList firstFrame = new LongList();
        private final LongList ttft = new LongList();
        private final LongList firstToolCall = new LongList();
        private final LongList latency = new LongList();

        void okStream(StreamOutcome outcome, long totalNanos) {
            ok.increment();
            chunks.add(outcome.chunks());
            if (outcome.firstContentNanos() < 0) noContent.increment();
            synchronized (this) {
                if (outcome.firstFrameNanos() >= 0) firstFrame.add(outcome.firstFrameNanos());
                if (outcome.firstContentNanos() >= 0) ttft.add(outcome.firstContentNanos());
                if (outcome.firstToolCallNanos() >= 0) firstToolCall.add(outcome.firstToolCallNanos());
                latency.add(totalNanos);
            }
        }

        void okNonStream(long totalNanos, boolean hasContent) {
            ok.increment();
            if (!hasContent) noContent.increment();
            synchronized (this) {
                latency.add(totalNanos);
            }
        }

        synchronized void error(String kind) {
            errors.increment();
            errorKinds.computeIfAbsent(kind, k -> new LongAdder()).increment();
        }

        synchronized long firstFrameSamples() {
            return firstFrame.size();
        }

        synchronized long ttftSamples() {
            return ttft.size();
        }

        synchronized long firstToolCallSamples() {
            return firstToolCall.size();
        }

        synchronized Map<String, Long> errorKindCounts() {
            Map<String, Long> out = new TreeMap<>();
            errorKinds.forEach((k, v) -> out.put(k, v.sum()));
            return out;
        }

        synchronized double firstFrameP50Ms() {
            return ms(p(firstFrame.sorted(), .5));
        }

        synchronized double ttftP50Ms() {
            return ms(p(ttft.sorted(), .5));
        }

        synchronized double firstToolCallP50Ms() {
            return ms(p(firstToolCall.sorted(), .5));
        }

        synchronized String summary(double seconds, Config cfg) {
            long[] ff = firstFrame.sorted();
            long[] t = ttft.sorted();
            long[] tc = firstToolCall.sorted();
            long[] l = latency.sorted();
            StringBuilder sb = new StringBuilder();
            sb.append("\n================ summary ================\n");
            sb.append(String.format(Locale.ROOT, "requests ok           : %d (%.1f req/s)%n", ok.sum(), ok.sum() / seconds));
            sb.append(String.format(Locale.ROOT, "errors                : %d %s%n", errors.sum(), errorKindCounts()));
            if (cfg.stream()) {
                sb.append(String.format(Locale.ROOT, "chunks/s              : %.0f%n", chunks.sum() / seconds));
                sb.append(String.format(Locale.ROOT, "firstFrame (n=%d) p50/p90/p99/max (ms): %s%n", ff.length, pct(ff)));
                sb.append(String.format(Locale.ROOT, "TTFT       (n=%d, no-content=%d) p50/p90/p99/max (ms): %s%n",
                        t.length, noContent.sum(), pct(t)));
                if (tc.length > 0) {
                    sb.append(String.format(Locale.ROOT, "firstTool  (n=%d) p50/p90/p99/max (ms): %s%n", tc.length, pct(tc)));
                }
            }
            sb.append(String.format(Locale.ROOT, "total      (n=%d) p50/p90/p99/max (ms): %s%n", l.length, pct(l)));
            return sb.toString();
        }

        synchronized String json(double seconds, Config cfg) {
            long[] ff = firstFrame.sorted();
            long[] t = ttft.sorted();
            long[] tc = firstToolCall.sorted();
            long[] l = latency.sorted();

            ObjectNode root = MAPPER.createObjectNode();
            root.put("concurrency", cfg.concurrency());
            root.put("durationSec", Math.round(seconds));
            root.put("stream", cfg.stream());
            root.put("ok", ok.sum());
            root.put("errors", errors.sum());
            ObjectNode errObj = root.putObject("errorKinds");
            errorKindCounts().forEach(errObj::put);
            root.put("rps", round(ok.sum() / seconds, 2));
            root.put("chunksPerSec", round(chunks.sum() / seconds, 1));

            root.put("firstFrameSamples", ff.length);
            setPctNode(root, "firstFrameMs", ff);
            root.put("ttftSamples", t.length);
            root.put("noContentSamples", noContent.sum());
            setPctNode(root, "ttftMs", t);
            root.put("firstToolCallSamples", tc.length);
            setPctNode(root, "firstToolCallMs", tc);
            root.put("totalSamples", l.length);
            setPctNode(root, "totalMs", l);

            try {
                return MAPPER.writeValueAsString(root) + "\n";
            } catch (JsonProcessingException e) {
                throw new IllegalStateException(e);
            }
        }

        private static void setPctNode(ObjectNode parent, String field, long[] sorted) {
            if (sorted.length == 0) {
                parent.putNull(field);
                return;
            }
            ObjectNode n = parent.putObject(field);
            n.put("p50", round(ms(p(sorted, .5)), 1));
            n.put("p90", round(ms(p(sorted, .9)), 1));
            n.put("p99", round(ms(p(sorted, .99)), 1));
            n.put("max", round(ms(p(sorted, 1)), 1));
        }

        private static String pct(long[] v) {
            if (v.length == 0) return "n/a";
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

        private static double round(double v, int digits) {
            double scale = Math.pow(10, digits);
            return Math.round(v * scale) / scale;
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

        int size() {
            return n;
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
}
