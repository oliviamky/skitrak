import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.MessageProperties;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class AsyncLeaderboardChannelPool implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(AsyncLeaderboardChannelPool.class.getName());
    private static final String EXCHANGE = "leaderboard.fanout";
    private static final int MAX_IN_FLIGHT = 32;
    private static final long CONFIRM_TIMEOUT = TimeUnit.SECONDS.toMillis(5);
    private final AtomicInteger inFlight = new AtomicInteger();
    private final AtomicInteger peakInFlight = new AtomicInteger();
    private final AtomicInteger peakPerChannel = new AtomicInteger();
    private final LongAdder publishAcked = new LongAdder();
    private final  LongAdder publishFailed = new  LongAdder();
    private final LongAdder publishTimeouts = new LongAdder();
    private final LongAdder backpressureRejected = new LongAdder();
    private final LongAdder confirmTotal = new LongAdder();
    private final AtomicLong confirmMax = new AtomicLong();

    private static final class Pending {
        final long sequence;
        final long started = System.currentTimeMillis();
        final CompletableFuture<Void> future = new CompletableFuture<>();
        Pending(long sequence) { this.sequence = sequence; }
    }

    private static final class Slot {
        final Object lock = new Object();
        Channel channel;
        final NavigableMap<Long, Pending> pending = new TreeMap<>();
    }

    private final Connection connection;
    private final List<Slot> slots = new ArrayList<>();
    private final ScheduledExecutorService watchdog = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "publisher-confirm-watchdog");
        t.setDaemon(true);
        return t;
    });
    private final ExecutorService cleanupExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "publisher-channel-cleanup");
        t.setDaemon(true);
        return t;
    });
    private final AtomicInteger next = new AtomicInteger();
    private final AtomicBoolean closed = new AtomicBoolean();

    public AsyncLeaderboardChannelPool(int poolSize) throws IOException, TimeoutException {
        if (poolSize < 1) throw new IllegalArgumentException("poolSize must be positive");
        ConnectionFactory f = new ConnectionFactory();
        f.setHost(RabbitBrokers.primaryHost());   // leaderboard fanout lives on the first broker
        f.setPort(5672);
        f.setUsername(System.getenv().getOrDefault("RABBITMQ_USER", "guest"));
        f.setPassword(System.getenv().getOrDefault("RABBITMQ_PASSWORD", "guest"));
        f.setAutomaticRecoveryEnabled(false); // fail pending publishes; restart required after connection loss
        f.setRequestedHeartbeat(30);
        connection = f.newConnection();
        try {
            for (int i = 0; i < poolSize; i++) {
                Slot s = new Slot();
                slots.add(s);
                synchronized (s.lock) { s.channel = createChannel(s); }
            }
            watchdog.scheduleWithFixedDelay(this::checkTimeouts, 250, 250, TimeUnit.MILLISECONDS);
            watchdog.scheduleWithFixedDelay(this::logMetrics, 5, 5, TimeUnit.SECONDS);
        } catch (IOException | RuntimeException e) {
            close();
            throw e;
        }
    }

    private Channel createChannel(Slot slot) throws IOException {
        Channel c = connection.createChannel();
        if (c == null) throw new IOException("Could not open publisher channel");
        try {
            c.exchangeDeclare(EXCHANGE, "fanout", true);
            c.confirmSelect();
            c.addConfirmListener(
                    (tag, multiple) -> onConfirm(slot, c, tag, multiple, true),
                    (tag, multiple) -> onConfirm(slot, c, tag, multiple, false)
            );
            c.addShutdownListener(cause -> retire(slot, c, cause));
            return c;
        } catch (IOException | RuntimeException e) {
            try { c.abort(); } catch (Exception ignored) { }
            throw e;
        }
    }

    public CompletableFuture<Void> publish(byte[] body) {
        if (body == null) return failedPublish(new IllegalArgumentException("body is null"));
        if (closed.get()) return failedPublish(new IOException("Publisher closed"));
        int start = Math.floorMod(next.getAndIncrement(), slots.size());
        for (int i = 0; i < slots.size(); i++) {
            Slot s = slots.get((start + i) % slots.size());
            Channel failedChannel = null;
            Throwable error = null;
            Pending created = null;
            synchronized (s.lock) {
                if (closed.get()) return failedPublish(new IOException("Publisher closed"));
                if (s.pending.size() >= MAX_IN_FLIGHT) continue;
                try {
                    if (!connection.isOpen()) {
                        throw new IOException("Publisher connection unavailable");
                    }
                    if (s.channel != null && !s.channel.isOpen()) {
                        throw new IOException("Publisher channel closed before outstanding confirms finished");
                    }
                    if (s.channel == null) s.channel = createChannel(s);
                    Channel c = s.channel;
                    long seq = c.getNextPublishSeqNo();
                    created = new Pending(seq);
                    s.pending.put(seq, created);
                    int total = inFlight.incrementAndGet();
                    peakInFlight.accumulateAndGet(total, Math::max);
                    peakPerChannel.accumulateAndGet(s.pending.size(), Math::max);
                    c.basicPublish(EXCHANGE, "", MessageProperties.PERSISTENT_TEXT_PLAIN, body);
                } catch (IOException | RuntimeException e) {
                    error = e;
                    failedChannel = s.channel;
                }
            }
            if (error != null) {
                if (failedChannel != null) retire(s, failedChannel, error);
                if (created != null) return created.future;
                return failedPublish(error);
            }
            return created.future;
        }
        backpressureRejected.increment();
        return failedPublish(new IOException("Publisher backpressure: all channels at in-flight limit"));
    }

    private void onConfirm(Slot s, Channel source, long seq, boolean multiple, boolean ack) {
        List<Pending> completed = new ArrayList<>();
        synchronized (s.lock) {
            if (s.channel != source) return; // stale confirm from retired channel
            if (multiple) {
                completed.addAll(s.pending.headMap(seq, true).values());
                s.pending.headMap(seq, true).clear();
            } else {
                Pending p = s.pending.remove(seq);
                if (p != null) completed.add(p);
            }
        }
        for (Pending p : completed) {
            long elapsedMs = System.currentTimeMillis() - p.started;
            inFlight.decrementAndGet();
            if (ack) {
                publishAcked.increment();
                confirmTotal.add(elapsedMs);
                confirmMax.accumulateAndGet(elapsedMs, Math::max);
                p.future.complete(null);
            } else {
                publishFailed.increment();
                p.future.completeExceptionally(
                        new IOException("Publisher NACK seq=" + p.sequence)
                );
            }
        }
    }

    /** Retire an entire channel generation. Safe when invoked from RabbitMQ callback thread. */
    private void retire(Slot s, Channel source, Throwable error) {
        List<Pending> failed;
        synchronized (s.lock) {
            if (s.channel != source) return;
            s.channel = null;
            failed = new ArrayList<>(s.pending.values());
            s.pending.clear();
        }
        // Never do blocking channel operations on RabbitMQ confirm/shutdown callback threads.
        try {
            cleanupExecutor.execute(() -> {
                try { source.abort(); }
                catch (IOException | RuntimeException e) {
                    LOG.log(Level.FINE, "Retired publisher channel", e);
                }
            });
        } catch (RejectedExecutionException ignored) {
            // close() has already closed the parent connection.
        }
        for (Pending p : failed) {
            inFlight.decrementAndGet();
            publishFailed.increment();
            p.future.completeExceptionally(new IOException("Publisher channel retired: seq=" + p.sequence, error));
        }
    }

    private void checkTimeouts() {
        try {
            long now = System.currentTimeMillis();
            for (Slot s : slots) {
                Channel overdue = null;
                synchronized (s.lock) {
                    if (!s.pending.isEmpty() && now - s.pending.firstEntry().getValue().started >= CONFIRM_TIMEOUT) {
                        overdue = s.channel;
                    }
                }
                if (overdue != null) {
                    publishTimeouts.increment();
                    retire(s, overdue, new TimeoutException("Publisher confirm exceeded 5 seconds"));
                }
            }
        } catch (RuntimeException e) {
            LOG.log(Level.SEVERE, "Publisher watchdog failure", e);
        }
    }

    private static CompletableFuture<Void> failed(Throwable e) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        result.completeExceptionally(e);
        return result;
    }

    @Override public void close() {
        if (!closed.compareAndSet(false, true)) return;
        watchdog.shutdownNow();
        for (Slot s : slots) {
            Channel c;
            synchronized (s.lock) { c = s.channel; }
            if (c != null) retire(s, c, new IOException("Publisher stopping"));
        }
        connection.abort();
        cleanupExecutor.shutdown();
    }

    private CompletableFuture<Void> failedPublish(Throwable e) {
        publishFailed.increment();
        return failed(e);
    }

    public boolean isHealthy() {
        return !closed.get() && connection.isOpen();
    }

    private void logMetrics() {
        long acked = publishAcked.sum();
        double avgConfirmMs = acked == 0 ? 0.0 : (double) confirmTotal.sum() / acked;
        long maxConfirmMs = confirmMax.get();
        LOG.info(String.format("PUBLISHER_METRICS inFlight=%d peak=%d " + "peakPerChannel=%d capacity=%d " +
                        "acked=%d failed=%d timeouts=%d " + "backpressure=%d avgConfirmMs=%.3f maxConfirmMs=%d",
                inFlight.get(), peakInFlight.get(), peakPerChannel.get(), slots.size() * MAX_IN_FLIGHT,
                acked, publishFailed.sum(), publishTimeouts.sum(), backpressureRejected.sum(), avgConfirmMs,
                maxConfirmMs));
    }
}
