import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.MessageProperties;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;

import util.TimeMetric;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.logging.Logger;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

// Required: pool and reuse channels — do NOT open one per publish.
// One ChannelPool talks to ONE broker and owns the queues of the resorts it is given;
// ShardedChannelPool puts several of these side by side. Each pool has its own in-flight window.
public class ChannelPool implements AutoCloseable{
    //Global channel pool
    private static final String EXCHANGE_NAME = "skitrak.exchange";
    private static final int POOL_COUNT = Integer.parseInt(System.getenv().getOrDefault("CHANNEL_POOL_SIZE", "64"));
    private static final int MAX_IN_FLIGHT = 1000;
    private static final int CONFIRM_TIMEOUT_SECONDS = 3;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private volatile boolean recovering;
    private final Semaphore window = new Semaphore(MAX_IN_FLIGHT);
    private final int channelCount;
    private final BlockingQueue<PublisherSlot> pool;
    private final Connection connection;
    private final String label;
    private final List<Integer> resorts;

    private static final Logger LOG = Logger.getLogger(ChannelPool.class.getName());
    private final TimeMetric borrowWait = new TimeMetric();
    private final TimeMetric permitWait = new TimeMetric();
    private final TimeMetric publishTime = new TimeMetric();
    private final TimeMetric confirmTime = new TimeMetric();
    private final AtomicInteger inFlight = new AtomicInteger();
    private final AtomicInteger peakInFlight = new AtomicInteger();
    private final AtomicIntegerArray channelPeaks;
    private final LongAdder acks = new LongAdder();
    private final LongAdder nacks = new LongAdder();
    private final LongAdder timeouts = new LongAdder();
    private final LongAdder failures = new LongAdder();

    private final ScheduledExecutorService reporter = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "publisher-metrics");
        thread.setDaemon(true);
        return thread;
    });

    /** One broker (the primary host) that owns every resort, as before sharding. */
    public ChannelPool() throws Exception{
        this(RabbitBrokers.primaryHost(), RabbitBrokers.resortsOf(0, 1));
    }

    /** One broker at {@code host} that owns only the queues of {@code resorts}. */
    public ChannelPool(String host, List<Integer> resorts) throws Exception {
        this(connectionFactory(host), POOL_COUNT, host, resorts);
    }

    private static ConnectionFactory connectionFactory(String host) {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setPort(5672);
        factory.setUsername(System.getenv().getOrDefault("RABBITMQ_USER", "guest"));
        factory.setPassword(System.getenv().getOrDefault("RABBITMQ_PASSWORD", "guest"));
        factory.setAutomaticRecoveryEnabled(true);
        factory.setTopologyRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(5000);
        factory.setRequestedHeartbeat(30);
        return factory;
    }

    public ChannelPool(ConnectionFactory factory) throws Exception {
        this(factory, POOL_COUNT);
    }

    public ChannelPool(ConnectionFactory factory, int channelCount) throws Exception {
        this(factory, channelCount, factory.getHost(), RabbitBrokers.resortsOf(0, 1));
    }

    public ChannelPool(ConnectionFactory factory, int channelCount, String label, List<Integer> resorts)
            throws Exception {
        this.label = label;
        this.resorts = resorts;
        this.channelCount = channelCount;
        this.pool = new ArrayBlockingQueue<>(channelCount);
        this.channelPeaks = new AtomicIntegerArray(channelCount);
        this.connection = factory.newConnection();
        try {
            if (connection instanceof Recoverable) {
                ((Recoverable) connection).addRecoveryListener(new RecoveryListener() {
                    @Override
                    public void handleRecoveryStarted(Recoverable recoverable) {
                        recovering = true;
                    }

                    @Override
                    public void handleRecovery(Recoverable recoverable) {
                        recovering = false;
                    }
                });
            }
            init();
            reporter.scheduleWithFixedDelay(() -> LOG.info(metricsSummary()), 10, 10, TimeUnit.SECONDS);
        } catch (Exception e) {
            close();
            throw e;
        }
    }

    /*
        Create one connection, precreate channels
    */
    private void init() throws Exception {
        try(Channel setupChannel = connection.createChannel()){
            setupChannel.exchangeDeclare(EXCHANGE_NAME, "topic", true);
            DeadLetterQueue.setup(setupChannel, resorts);
            for (int i : resorts) {
                String routingKey = "resort." + i;
                setupChannel.queueDeclare(routingKey, true, false, false, null);
                setupChannel.queueBind(routingKey, EXCHANGE_NAME, routingKey);
            }
        }
        for (int number = 1; number <= channelCount; number++) {
            pool.add(createSlot(number));
        }
    }

    public CompletableFuture<Void> publishAsync(String resortId, String message)
            throws IOException, InterruptedException {
        if (closed.get()) {
            failures.increment();
            throw new IOException("RabbitMQ ChannelPool is closed");
        }
        CompletableFuture<Void> confirmation = new CompletableFuture<>();
        long waitStart = System.nanoTime();
        try {
            if (!window.tryAcquire(5, TimeUnit.SECONDS)) {
                throw new IOException("Timed out waiting for a RabbitMQ publish permit");
            }
        } catch (IOException | InterruptedException e) {
            failures.increment();
            throw e;
        } finally {
            permitWait.record(waitStart, System.nanoTime());
        }
        confirmation.whenComplete((ignored, failure) -> {
            if (failure == null) acks.increment();
            else if (failure instanceof PublishNack) nacks.increment();
            else if (failure instanceof TimeoutException) timeouts.increment();
            else failures.increment();
            window.release();
        });
        PublisherSlot slot;
        try {
            slot = borrowSlot();
        } catch (IOException | InterruptedException | RuntimeException e) {
            confirmation.completeExceptionally(e);
            throw e;
        }

        try {
            long sequence = slot.channel.getNextPublishSeqNo();
            long confirmStart = System.nanoTime();
            peakInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            channelPeaks.accumulateAndGet(slot.number - 1, slot.inFlight.incrementAndGet(), Math::max);
            confirmation.whenComplete((ignored, failure) -> {
                if (failure == null || failure instanceof PublishNack) {
                    confirmTime.record(confirmStart, System.nanoTime());
                }
                slot.pending.remove(sequence, confirmation);
                slot.inFlight.decrementAndGet();
                inFlight.decrementAndGet();
            });
            // Register before publishing because an ACK can arrive before basicPublish returns.
            slot.pending.put(sequence, confirmation);
            if (closed.get() || recovering || slot.retired.get() || !slot.channel.isOpen()) {
                confirmation.completeExceptionally(new IOException("RabbitMQ publisher channel is closed"));
            } else {
                String routingKey = "resort." + resortId;
                byte[] body = message.getBytes(StandardCharsets.UTF_8);
                long publishStart = System.nanoTime();
                try {
                    // basic.return precedes the confirm and carries the original properties.
                    slot.channel.basicPublish(EXCHANGE_NAME, routingKey, true,
                            MessageProperties.PERSISTENT_TEXT_PLAIN.builder()
                                    .correlationId(Long.toString(sequence)).build(), body);
                } finally {
                    publishTime.record(publishStart, System.nanoTime());
                }
            }
        } catch (IOException | RuntimeException e) {
            // A failed write can leave the broker and client on different sequence numbers.
            confirmation.completeExceptionally(e);
            retire(slot, e);
            throw e;
        } finally {
            returnSlot(slot);
        }
        return confirmation.orTimeout(CONFIRM_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private PublisherSlot borrowSlot() throws IOException, InterruptedException {
        if (closed.get()) {
            throw new IOException("RabbitMQ ChannelPool is closed");
        }
        long waitStart = System.nanoTime();
        PublisherSlot slot;
        try {
            slot = pool.poll(5, TimeUnit.SECONDS);
        } finally {
            borrowWait.record(waitStart, System.nanoTime());
        }
        if (slot == null) {
            throw new IOException("Timed out waiting for RabbitMQ channel");
        }
        try {
            if (closed.get() || recovering || !connection.isOpen()) {
                throw new IOException("RabbitMQ publisher connection is unavailable");
            }
            if (!slot.retired.get() && slot.channel.isOpen()) {
                return slot;
            }
            retire(slot, new IOException("RabbitMQ publisher channel is closed"));
            abortQuietly(slot.recoverableChannel);
            return createSlot(slot.channel.getChannelNumber());
        } catch (IOException | RuntimeException e) {
            // Keep the pool entry available for another replacement attempt after recovery.
            returnSlot(slot);
            throw e;
        }
    }

    private void returnSlot(PublisherSlot slot) {
        if (!closed.get()) {
            pool.add(slot);
            if (!closed.get() || !pool.remove(slot)) {
                return;
            }
        }
        retire(slot, new IOException("RabbitMQ ChannelPool is closed"));
    }

    private static final class PublisherSlot {
        final int number;
        final AtomicInteger inFlight = new AtomicInteger();
        final Channel recoverableChannel;
        final Channel channel;
        final AtomicBoolean retired = new AtomicBoolean(false);
        final ConcurrentNavigableMap<Long, CompletableFuture<Void>> pending = new ConcurrentSkipListMap<>();

        PublisherSlot(int number, Channel recoverableChannel, Channel channel) {
            this.number = number;
            this.recoverableChannel = recoverableChannel;
            this.channel = channel;
        }
    }

    private PublisherSlot createSlot(int number) throws IOException {
        // Each pool entry owns its channel number across replacements.
        Channel recoverableChannel = connection.createChannel(number);
        if (recoverableChannel == null) {
            throw new IOException("Failed to create RabbitMQ channel");
        }
        // Bind publishes and callbacks to one physical channel. Recovery can reset sequence numbers.
        Channel channel = recoverableChannel instanceof AutorecoveringChannel
                ? ((AutorecoveringChannel) recoverableChannel).getDelegate()
                : recoverableChannel;
        PublisherSlot slot = new PublisherSlot(number, recoverableChannel, channel);
        try {
            channel.addShutdownListener(cause -> retire(slot, cause));
            channel.addReturnListener(returned -> {
                long sequence = Long.parseLong(returned.getProperties().getCorrelationId());
                settle(slot, sequence, false, new IOException("RabbitMQ returned unroutable publish: "
                        + returned.getReplyText()));
            });
            channel.addConfirmListener(
                    (sequence, multiple) -> settle(slot, sequence, multiple, null),
                    (sequence, multiple) -> settle(slot, sequence, multiple,
                            new PublishNack(sequence))
            );
            channel.confirmSelect();
            return slot;
        } catch (IOException | RuntimeException e) {
            abortQuietly(recoverableChannel);
            throw e;
        }
    }

    private static void settle(PublisherSlot slot, long sequence, boolean multiple, IOException failure) {
        if (multiple) {
            drain(slot.pending.headMap(sequence, true), failure);
        } else {
            CompletableFuture<Void> confirmation = slot.pending.remove(sequence);
            if (confirmation != null) {
                complete(confirmation, failure);
            }
        }
    }

    private static void drain(ConcurrentNavigableMap<Long, CompletableFuture<Void>> pending, Throwable failure) {
        Map.Entry<Long, CompletableFuture<Void>> entry;
        while ((entry = pending.pollFirstEntry()) != null) {
            complete(entry.getValue(), failure);
        }
    }

    private static void complete(CompletableFuture<Void> confirmation, Throwable failure) {
        if (failure == null) {
            confirmation.complete(null);
        } else {
            confirmation.completeExceptionally(failure);
        }
    }

    private static void retire(PublisherSlot slot, Throwable failure) {
        slot.retired.set(true);
        drain(slot.pending, failure);
    }

    private static void abortQuietly(Channel channel) {
        try {
            channel.abort();
        } catch (IOException | RuntimeException ignored) {
        }
    }

    private static final class PublishNack extends IOException {
        PublishNack(long sequence) {
            super("RabbitMQ publish NACK for sequence " + sequence);
        }
    }

    public String metricsSummary() {
        return "PUBLISHER_METRICS broker=" + label + " acks=" + acks.sum() + " nacks=" + nacks.sum() + " timeouts=" + timeouts.sum()
                + " publishFailures=" + failures.sum() + " inFlight=" + inFlight.get() + " peakInFlight=" + peakInFlight.get()
                + " availablePermits=" + window.availablePermits() + " availableSlots=" + pool.size()
                + " peakInFlightByChannel=" + channelPeaks
                + " | " + borrowWait.summaryWithLabel("borrowWait")
                + " | " + permitWait.summaryWithLabel("semaphoreWait")
                + " | " + publishTime.summaryWithLabel("basicPublish")
                + " | " + confirmTime.summaryWithLabel("confirmation");
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        PublisherSlot slot;
        reporter.shutdownNow();
        IOException failure = new IOException("RabbitMQ ChannelPool is closed");
        while ((slot = pool.poll()) != null) {
            retire(slot, failure);
        }
        connection.abort();
    }

}
