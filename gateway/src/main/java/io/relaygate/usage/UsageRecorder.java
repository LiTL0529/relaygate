package io.relaygate.usage;

import io.relaygate.config.RelayGateProperties;
import io.relaygate.metrics.GatewayMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Asynchronous, batched usage writer.
 * <p>
 * The request path only does a non-blocking {@code offer} into a bounded queue; a single writer thread drains it
 * and writes in JDBC batches (flushed by size or by time). This keeps blocking JDBC off the Netty event loop and
 * turns N inserts into N/batchSize round trips. When the queue is full the event is dropped and counted rather
 * than slowing down traffic - billing accuracy degrades visibly (metric) instead of availability.
 * <p>
 * For multi-node production the queue can be swapped for Kafka / RocketMQ (same event, durable across restarts).
 */
@Component
public class UsageRecorder implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(UsageRecorder.class);

    private final ArrayBlockingQueue<UsageEvent> queue;
    private final UsageRepository repository;
    private final GatewayMetrics metrics;
    private final int batchSize;
    private final long flushIntervalMillis;
    private volatile boolean running;
    private Thread writer;

    public UsageRecorder(RelayGateProperties props, UsageRepository repository, GatewayMetrics metrics) {
        this.queue = new ArrayBlockingQueue<>(props.usage().bufferSize());
        this.repository = repository;
        this.metrics = metrics;
        this.batchSize = props.usage().batchSize();
        this.flushIntervalMillis = props.usage().flushInterval().toMillis();
        metrics.gauge("relaygate.usage.queue", queue, ArrayBlockingQueue::size);
    }

    public void record(UsageEvent event) {
        if (!queue.offer(event)) metrics.usageDropped();
    }

    private void loop() {
        List<UsageEvent> batch = new ArrayList<>(batchSize);
        long deadline = 0;
        while (running || !queue.isEmpty() || !batch.isEmpty()) {
            try {
                UsageEvent e = queue.poll(50, TimeUnit.MILLISECONDS);
                if (e != null) {
                    if (batch.isEmpty()) deadline = System.currentTimeMillis() + flushIntervalMillis;
                    batch.add(e);
                    queue.drainTo(batch, batchSize - batch.size());
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                running = false;
            }
            if (!batch.isEmpty() && (batch.size() >= batchSize || System.currentTimeMillis() >= deadline || !running)) {
                flush(batch);
                batch = new ArrayList<>(batchSize);
            }
        }
    }

    private void flush(List<UsageEvent> batch) {
        for (int attempt = 1; ; attempt++) {
            try {
                repository.insertBatch(batch);
                metrics.usageWritten(batch.size());
                return;
            } catch (RuntimeException ex) {
                if (attempt >= 3) {
                    log.error("dropping {} usage events after {} attempts", batch.size(), attempt, ex);
                    for (int i = 0; i < batch.size(); i++) metrics.usageDropped();
                    return;
                }
                try {
                    Thread.sleep(200L * attempt);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    @Override
    public void start() {
        running = true;
        writer = Thread.ofPlatform().name("usage-writer").daemon(true).start(this::loop);
    }

    @Override
    public void stop() {
        running = false;
        if (writer != null) {
            try {
                writer.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** Stop after the web server (higher phase stops first) so in-flight requests can still record usage. */
    @Override
    public int getPhase() {
        return Integer.MIN_VALUE + 1000;
    }
}
