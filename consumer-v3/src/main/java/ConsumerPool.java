import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.mongodb.client.MongoCollection;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCursor;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import com.mongodb.client.model.ReplaceOptions;
import com.rabbitmq.client.*;
import model.QueueMessage;
import model.SkierNode;
import org.bson.Document;
import util.ConsumerLag;
import util.MongoDB;
import util.TimeMetric;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.logging.Level;
import java.util.logging.Logger;

public class ConsumerPool implements AutoCloseable {

    private static final Logger logger = Logger.getLogger(ConsumerPool.class.getName());
    private static final int MAX_RETRIES = 3;
    private static final int RESORT_COUNT = 10;
    private static final int MIN_THREADS = 10;
    private static final int BROADCAST_CHANNEL_COUNT = 5;
    private static final boolean DYNAMIC_SCALING = Boolean.parseBoolean(System.getenv().getOrDefault("DYNAMIC_SCALING", "true"));
    private static final int THREAD_COUNT = Integer.parseInt(System.getenv().getOrDefault("CONSUMER_THREADS", "10"));
    private final int maxThreads;
    private final ThreadPoolExecutor consumerPool;
    private final CompletableFuture<String> fatalStop = new CompletableFuture<>();
    private final LongAdder rejectedCallbacks = new LongAdder();
    private final LongAdder rejectedAggregations = new LongAdder();

    private final List<Channel> channels = new ArrayList<>();
    // One connection (and one monitor channel) per RabbitMQ broker; a resort's queue lives on broker (resort - 1) % N.
    private final List<Connection> connections = new ArrayList<>();
    private final List<Channel> monitorChannels = new ArrayList<>();
    private AutoScale autoScale;
    private AsyncLeaderboardBroadcast leaderboardPublisher;

    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicLong receivedTotal = new AtomicLong(0);
    private final AtomicLong consumedTotal = new AtomicLong(0);
    private final AtomicLong recoveryStarted = new AtomicLong();
    private final AtomicLong recoveryCompleted = new AtomicLong();
    private final LongAdder workerBusyNanos = new LongAdder();
    private final int prefetchCount = Integer.parseInt(System.getenv().getOrDefault("PREFETCH_COUNT", "50"));
    private final int batchAckSize = Integer.parseInt(System.getenv().getOrDefault("BATCH_ACK_SIZE", "1"));
    private final AtomicLong ackCalls = new AtomicLong(0);
    private final List<BatchAckState> ackStates = new ArrayList<>();
    private final ScheduledExecutorService ackScheduler = Executors.newSingleThreadScheduledExecutor();

    private static final long ACK_FLUSH_MS = 50;
    private static final long SHUTDOWN_TIMEOUT_MS = 30_000;

    private final List<String> consumerTags = new ArrayList<>();
    private final List<CountDownLatch> cancelCompleted = new ArrayList<>();
    private final TimeMetric jsonSerialization = new TimeMetric();

    private static final Gson gson = new Gson();
    private final Aggregator aggregator;
    private final List<ThreadPoolExecutor> aggregationPools = new ArrayList<>();
    private MongoDB mongo;
    private MongoBatchWriter dbWriter;
    private final ScheduledExecutorService leaderboardScheduler = Executors.newSingleThreadScheduledExecutor();
    private final AtomicLong leaderboardVersion = new AtomicLong(0);
    private long lastRefreshedVersion = -1;
    private long lastRefreshStartedAt = 0;
    // Admission and checkpoint are mutually exclusive. In-flight completion never takes the gate.
    private final ReentrantReadWriteLock checkpointGate = new ReentrantReadWriteLock(true);
    private final Semaphore checkpointSlots = new Semaphore(RESORT_COUNT * prefetchCount);
    private final AtomicBoolean snapshotValid = new AtomicBoolean(true);
    private final TimeMetric redisProjectionQueueWait = new TimeMetric();
    private final TimeMetric redisProjectionBatchTime = new TimeMetric();
    private RedisBuckets redisBuckets;
    private ThreadPoolExecutor redisProjectionPool;
    private MongoCollection<Document> projectionState;
    private boolean redisReady;
    private final ConsumerLag consumerLag = new ConsumerLag();
    private boolean startAttempted = false;


    public ConsumerPool(int maxThreads) {
        if (maxThreads < MIN_THREADS) {
            throw new IllegalArgumentException("maxThreads must be >= 5");
        }
        if (prefetchCount < 1 || prefetchCount > 65535) {
            throw new IllegalArgumentException("Invalid prefetch count");
        }
        if (batchAckSize < 1 || batchAckSize > prefetchCount) {
            throw new IllegalArgumentException("BATCH_ACK_SIZE must be between 1 and PREFETCH_COUNT");
        }
        aggregator = new Aggregator();
        this.maxThreads = maxThreads;
        AtomicInteger threadId = new AtomicInteger(0);
        int initialThreads = DYNAMIC_SCALING ? MIN_THREADS : maxThreads;
        consumerPool = new ThreadPoolExecutor(initialThreads, maxThreads, 60L, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(RESORT_COUNT * prefetchCount),
                task -> new Thread(task, "consumer-" + threadId.incrementAndGet()), (task, executor) -> {
                    rejectedCallbacks.increment();
                    if (!closed.get()) {
                        fatalStop.complete("Callback executor rejected work");
                    }
                    throw new RejectedExecutionException("Callback executor rejected work");
                }) {
            private final ThreadLocal<Long> taskStart = new ThreadLocal<>();
            @Override
            protected void beforeExecute(Thread thread, Runnable task) {
                super.beforeExecute(thread, task);
                taskStart.set(System.nanoTime());
            }

            @Override
            protected void afterExecute(Runnable task, Throwable error) {
                try {
                    Long start = taskStart.get();
                    if (start != null) {
                        workerBusyNanos.add(System.nanoTime() - start);
                    }
                } finally {
                    taskStart.remove();
                    super.afterExecute(task, error);
                }
            }
        };
    }

    public void start(ConnectionFactory factory) throws IOException, TimeoutException {
        boolean initStarted = false;
        try{
            synchronized (this){
                if (started.get()) {
                    throw new IllegalStateException("ConsumerPool already started");
                }
                if (closed.get()) {
                    throw new IllegalStateException("ConsumerPool already closed");
                }
                if(startAttempted){
                    throw new IllegalStateException("ConsumerPool already started");
                }
                startAttempted = true;
                initStarted = true;
                int dbBatchSize = Integer.parseInt(System.getenv().getOrDefault("DB_BATCH_SIZE", "500"));
                int dbFlushMs = Integer.parseInt(System.getenv().getOrDefault("DB_FLUSH_MS", "100"));
                int dbWriterThreads = Integer.parseInt(System.getenv().getOrDefault("DB_WRITER_THREADS", "1"));
                if (dbBatchSize > RESORT_COUNT * prefetchCount) {
                    throw new IllegalArgumentException("DB batch size exceeds total prefetch");
                }
                mongo = new MongoDB();
                mongo.getDatabase().runCommand(new Document("ping", 1));
                util.SwipeBson.requireCompactSchema(mongo.getDatabase());
                projectionState = mongo.getDatabase().getCollection("projection_state")
                        .withWriteConcern(WriteConcern.ACKNOWLEDGED.withJournal(true));
                // Invalidate the old read generation before rebuilding. Only one Consumer JVM may own it.
                setRedisDirty();
                if (Boolean.parseBoolean(System.getenv().getOrDefault("REDIS_BUCKETS_ENABLED", "false"))) {
                    redisBuckets = RedisBuckets.openOptional();
                }
                if (redisBuckets != null) {
                    int projectionThreads = Math.max(1, Integer.parseInt(System.getenv().getOrDefault("REDIS_PROJECTION_THREADS", "2")));
                    java.util.concurrent.atomic.AtomicInteger projectionThreadId = new java.util.concurrent.atomic.AtomicInteger();
                    redisProjectionPool = new ThreadPoolExecutor(projectionThreads, projectionThreads, 0, TimeUnit.MILLISECONDS,
                            new ArrayBlockingQueue<>(2 * dbWriterThreads),
                            r -> new Thread(r, "redis-projection-" + projectionThreadId.incrementAndGet()),
                            (task, executor) -> {
                                if (executor.isShutdown()) throw new RejectedExecutionException("Redis projection stopped");
                                try { executor.getQueue().put(task); }
                                catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new RejectedExecutionException(e); }
                            });
                    logger.info("REDIS_PROJECTION_CONFIG threads=" + projectionThreads);
                }
                restoreFromMongo();
                refreshLeaderboards(); // initial committed snapshot, before registering any callback
                if (Boolean.parseBoolean(System.getenv("REDIS_BUCKETS_ENABLED"))) {
                    if (redisBuckets != null && redisReady && !fatalStop.isDone()) {
                        logger.info("REDIS_STARTUP_READY namespace=" + redisBuckets.namespace);
                    } else {
                        logger.warning("REDIS_STARTUP_DEGRADED");
                    }
                }
                dbWriter = new MongoBatchWriter(mongo.getDatabase().getCollection("swipes"),
                        dbBatchSize, dbFlushMs, RESORT_COUNT * prefetchCount, dbWriterThreads,
                        docs -> {
                            if (redisProjectionPool == null || !redisBuckets.isValid()) return CompletableFuture.completedFuture(null);
                            long queuedAt = System.nanoTime();
                            return CompletableFuture.runAsync(() -> {
                                long startedAt = System.nanoTime();
                                redisProjectionQueueWait.record(queuedAt, startedAt);
                                try {
                                    redisBuckets.addBatch(docs);
                                } finally {
                                    redisProjectionBatchTime.record(startedAt, System.nanoTime());
                                }
                            }, redisProjectionPool);
                        }, error -> requestRecovery("MongoDB write unavailable", error));
                logger.info("DB_WRITER_CONFIG batchSize=" + dbBatchSize + " flushMs=" + dbFlushMs
                        + " writerThreads=" + dbWriterThreads);
                factory.setAutomaticRecoveryEnabled(true);
                factory.setTopologyRecoveryEnabled(true);
                if (!DYNAMIC_SCALING) {
                    consumerPool.prestartAllCoreThreads();
                }
                for (String host : RabbitBrokers.hosts()) {
                    factory.setHost(host);
                    Connection connection = factory.newConnection(consumerPool);
                    connections.add(connection);
                    if (connection instanceof Recoverable) {
                        Recoverable recoverable = (Recoverable) connection;
                        recoverable.addRecoveryListener(new RecoveryListener() {
                            @Override
                            public void handleRecoveryStarted(Recoverable r) {
                                long count = recoveryStarted.incrementAndGet();
                                logger.info("CONSUMER_RECOVERY_STARTED broker=" + host + " count=" + count);
                            }
                            @Override
                            public void handleRecovery(Recoverable r) {
                                long count = recoveryCompleted.incrementAndGet();
                                logger.info("CONSUMER_RECOVERY_COMPLETED broker=" + host + " count=" + count);
                            }
                        });
                    }
                }
                leaderboardPublisher = new AsyncLeaderboardBroadcast(BROADCAST_CHANNEL_COUNT);
                for (int i = 0; i < RESORT_COUNT; i++) {
                    Channel channel = connections.get(RabbitBrokers.brokerFor(i + 1, connections.size())).createChannel();
                    channel.basicQos(prefetchCount);
                    channels.add(channel);
                }
                for (int resortId = 1; resortId <= RESORT_COUNT; resortId++) {
                    Channel channel = channels.get(resortId - 1);
                    String queueName = "resort." + resortId;
                    channel.queueDeclarePassive(queueName);
                    int finalResortId = resortId;
                    ThreadPoolExecutor aggregationPool = new ThreadPoolExecutor(1, 1,
                                    0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(prefetchCount),
                                    task -> new Thread(task, "aggregation-" + finalResortId),
                                    new ThreadPoolExecutor.AbortPolicy());
                    aggregationPools.add(aggregationPool);
                    BatchAckState ackState = new BatchAckState(channel, batchAckSize, prefetchCount,
                            ackCalls, consumedTotal, reason -> fatalStop.complete(reason + ": " + queueName));
                    ackStates.add(ackState);
                    // Bound unfinished work across recovery generations, not just broker deliveries.
                    Semaphore workSlots = new Semaphore(prefetchCount);
                    channel.addShutdownListener(signal -> {
                        if (!signal.isInitiatedByApplication() && !signal.isHardError() && !closed.get()) {
                            fatalStop.complete("Consumer channel failed: " + queueName + " " + signal);
                        }
                    });
                    // Delivery callbacks are serialized per consumer; persistence can finish out of order.
                    java.util.concurrent.atomic.AtomicReference<CompletableFuture<Boolean>> previous =
                            new java.util.concurrent.atomic.AtomicReference<>(CompletableFuture.completedFuture(true));
                    DeliverCallback callback = (consumerTag, delivery) -> {
                        if (fatalStop.isDone()) return;
                        long deliveryTag = delivery.getEnvelope().getDeliveryTag();
                        long receivedAtMs = System.currentTimeMillis();
                        try {
                            workSlots.acquire();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            fatalStop.complete("Delivery intake interrupted: " + queueName);
                            return;
                        }
                        boolean handedOff = false;
                        boolean tracked = false;
                        checkpointGate.readLock().lock();
                        try {
                            if (fatalStop.isDone() || !ackState.register(deliveryTag)) return;
                            receivedTotal.incrementAndGet();
                            QueueMessage swipe;
                            Date timestamp;
                            try {
                                long start = System.nanoTime();
                                String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
                                swipe = gson.fromJson(json, QueueMessage.class);
                                jsonSerialization.record(start, System.nanoTime());
                                validate(swipe, queueName, finalResortId);
                                timestamp = Date.from(Instant.parse(swipe.getTimestamp()));
                                consumerLag.record(receivedAtMs - timestamp.getTime());
                            } catch (JsonParseException | IllegalArgumentException | IllegalStateException | DateTimeParseException e) {
                                logger.log(Level.WARNING, "Invalid message; rejecting: " + queueName, e);
                                try {
                                    ackState.complete(deliveryTag, false);
                                } catch (IOException | RuntimeException nackError) {
                                    logger.log(Level.SEVERE, "NACK failed", nackError);
                                }
                                return;
                            }
                            // Before any raw write can start, invalidate the Redis read generation.
                            invalidateRedisBeforeAdmission();
                            if (!checkpointSlots.tryAcquire()) throw new IllegalStateException("Checkpoint slots exhausted");
                            tracked = true;
                            CompletableFuture<Void> persisted = dbWriter.submit(swipe, timestamp);
                            CompletableFuture<Boolean> aggregated = aggregateInOrder(previous, persisted, aggregationPool, () -> {
                                if (fatalStop.isDone()) throw new IllegalStateException("Recovery in progress");
                                return retryThreeTimes(swipe, queueName);
                            });
                            CompletableFuture<Void> checked = aggregated.handle((ok, error) -> {
                                if (error == null && Boolean.TRUE.equals(ok)) {
                                    leaderboardVersion.incrementAndGet();
                                } else if (!isEventPayloadConflict(error)) {
                                    snapshotValid.set(false);
                                    logger.warning("CHECKPOINT_INVALID: restart/rebuild required");
                                }
                                return null;
                            });
                            handedOff = true;
                            ackAfterBoth(checked, aggregated, ackState, deliveryTag, () -> {
                                checkpointSlots.release();
                                workSlots.release();
                            });
                        } catch (RuntimeException e) {
                            if (tracked) snapshotValid.set(false);
                            logger.log(Level.SEVERE, "Delivery intake failed: " + queueName, e);
                            fatalStop.complete("Delivery intake failed: " + queueName);
                        } finally {
                            if (!handedOff) {
                                if (tracked) checkpointSlots.release();
                                workSlots.release();
                            }
                            checkpointGate.readLock().unlock();
                        }
                    };
                    CountDownLatch cancelDone = new CountDownLatch(1);
                    DefaultConsumer consumer = new DefaultConsumer(channel) {
                        @Override
                        public synchronized void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties,
                                                                byte[] body) throws IOException {
                            callback.handle(consumerTag, new Delivery(envelope, properties, body));
                        }
                        @Override
                        public void handleCancelOk(String consumerTag) {
                            cancelDone.countDown();
                        }
                        @Override
                        public void handleCancel(String consumerTag) {
                            logger.warning("Consumer cancelled: " + consumerTag);
                            if (!closed.get()) fatalStop.complete("Consumer cancelled: " + queueName);
                            cancelDone.countDown();
                        }
                    };
                    String consumerTag = channel.basicConsume(queueName, false, consumer);
                    consumerTags.add(consumerTag);
                    cancelCompleted.add(cancelDone);
                }
                if (batchAckSize > 1) {
                    ackScheduler.scheduleWithFixedDelay(() -> {
                        for (BatchAckState state : ackStates) {
                            try {
                                state.flush();
                            } catch (IOException | RuntimeException e) {
                                logger.log(Level.WARNING, "ACK flush failed", e);
                            }
                        }
                    }, ACK_FLUSH_MS, ACK_FLUSH_MS, TimeUnit.MILLISECONDS);
                }
                for (Connection connection : connections) {
                    monitorChannels.add(connection.createChannel());
                }
                started.set(true);
                autoScale = new AutoScale(this, monitorChannels);
                autoScale.start();
                leaderboardScheduler.scheduleWithFixedDelay(
                        this::refreshLeaderboards,
                        0,
                        30,
                        TimeUnit.SECONDS);
                logger.info("ConsumerPool started: channels=" + channels.size() +
                        ", registrations=" + consumerTags.size() +
                        ", initialThreads=" + getConfiguredThreads() +
                        ", maxThreads=" + maxThreads +
                        ", prefetch=" + prefetchCount +
                        ", dynamicScaling=" + DYNAMIC_SCALING +
                        ", poolSize=" + getPoolSize() +
                        ", batchAckSize=" + batchAckSize);
            }
        } catch (IOException | TimeoutException | RuntimeException e){
            if(initStarted){
                try{
                    close();
                } catch (Exception cleanupError){
                    e.addSuppressed(cleanupError);
                }
            }
            throw e;
        }

    }

    public boolean isDynamicScalingEnabled() {
        return DYNAMIC_SCALING;
    }

    public int getConfiguredThreads() {
        return consumerPool.getCorePoolSize();
    }

    public int getPoolSize() {
        return consumerPool.getPoolSize();
    }

    public int getActiveThreads() {
        return consumerPool.getActiveCount();
    }

    public int getMaxThreads() {
        return maxThreads;
    }

    public long getReceivedTotal(){
        return receivedTotal.get();
    }

    public long getConsumedTotal(){
        return consumedTotal.get();
    }

    private void validate(QueueMessage swipe, String queueName, int resortId) {
        if (swipe == null || !String.valueOf(resortId).equals(swipe.getResortID())) {
            throw new IllegalArgumentException("Invalid resortID for " + queueName);
        }
        if (swipe.getEventID() == null || swipe.getEventID().isEmpty() || swipe.getDayID() == null ||
                swipe.getDayID().isEmpty() || swipe.getSkierID() == null || swipe.getSkierID().isEmpty() ||
                swipe.getVertical() <= 0) {
            throw new IllegalArgumentException("Invalid swipe event");
        }
        if (!UUID.fromString(swipe.getEventID()).toString().equals(swipe.getEventID())) {
            throw new IllegalArgumentException("Noncanonical event ID");
        }
        if (swipe.getLiftID() == null || !swipe.getLiftID().matches("[0-9]+") || swipe.getTime() < 1
                || swipe.getTime() > 360) {
            throw new IllegalArgumentException("Invalid lift or time");
        }
        // Validate the canonical numeric wire IDs before either aggregation or persistence.
        util.SwipeBson.numericId(swipe.getDayID());
        util.SwipeBson.numericId(swipe.getSkierID());
        util.SwipeBson.numericId(swipe.getLiftID());
        if (swipe.getTimestamp() == null) {
            throw new IllegalArgumentException("Missing timestamp");
        }
    }

    // A quarantined delivery occupies its position in resort order, but cannot poison its successor.
    static CompletableFuture<Boolean> aggregateInOrder(java.util.concurrent.atomic.AtomicReference<CompletableFuture<Boolean>> previous,
            CompletableFuture<Void> persisted, Executor executor, java.util.function.BooleanSupplier aggregate) {
        CompletableFuture<Boolean> aggregated = previous.get().thenCompose(ok -> {
            if (!ok) throw new IllegalStateException("Previous aggregation failed");
            return persisted.thenApplyAsync(ignored -> aggregate.getAsBoolean(), executor);
        });
        previous.set(aggregated.exceptionally(error -> {
            if (isEventPayloadConflict(error)) return true;
            throw new CompletionException(error);
        }));
        return aggregated;
    }

    static boolean isEventPayloadConflict(Throwable error) {
        while (error instanceof CompletionException || error instanceof ExecutionException)
            error = error.getCause();
        return error instanceof EventPayloadConflictException;
    }

    public static void ackAfterBoth(CompletableFuture<Void> persisted, CompletableFuture<Boolean> aggregated,
                                    BatchAckState ackState, long deliveryTag, Runnable release) {
        CompletableFuture.allOf(persisted, aggregated).whenComplete((ignored, error) -> {
            try {
                boolean success = error == null && Boolean.TRUE.equals(aggregated.join());
                if (error != null) logger.log(Level.WARNING, "Persistence or aggregation failed", error);
                if (success) ackState.complete(deliveryTag, true);
                else if (isEventPayloadConflict(error)) ackState.complete(deliveryTag, false);
                else ackState.preserveForRecovery(deliveryTag);
            } catch (IOException | RuntimeException e) {
                logger.log(Level.SEVERE, "ACK/NACK failed; delivery state uncertain", e);
            } finally {
                release.run();
            }
        });
    }

    public boolean retryThreeTimes(QueueMessage swipe, String queueName) {
        for (int attempt = 0; attempt <= MAX_RETRIES; attempt++) {
            try {
                boolean needsBroadcast = aggregator.processEvent(swipe);
                if (needsBroadcast) {
                    TopN topN = aggregator.getLeaderboard(swipe.getResortID(), swipe.getDayID());
                    if (topN == null) {
                        throw new IllegalStateException("Leaderboard missing");
                    }
                    List<SkierNode> rankings = topN.getRankings();
                    leaderboardPublisher.publish(swipe.getResortID(), swipe.getDayID(), rankings)
                            .get(6, TimeUnit.SECONDS);
                    Aggregator.markConfirmed(swipe.getEventID());
                }
                return true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.log(Level.WARNING, "Processing interrupted", e);
                return false;
            } catch (IllegalArgumentException e) {
                logger.log(Level.SEVERE, "Invalid event: " + queueName, e);
                return false;
            } catch (ExecutionException | TimeoutException e) {
                logger.log(Level.WARNING, "Publisher failed, attempt " + (attempt + 1), e);
            } catch (RuntimeException e) {
                logger.log(Level.WARNING, "Processing failed, attempt " + (attempt + 1), e);
            }
        }
        return false;
    }

    public synchronized void scaleThreads(int nextSize) {
        if (!started.get() || closed.get()) {
            throw new IllegalStateException("ConsumerPool is not running");
        }
        if (!DYNAMIC_SCALING) {
            throw new IllegalStateException("Dynamic scaling is disabled");
        }
        if (nextSize < MIN_THREADS || nextSize > maxThreads) {
            throw new IllegalArgumentException("Invalid thread count: " + nextSize);
        }
        int before = consumerPool.getCorePoolSize();
        if (before == nextSize) {
            return;
        }
        consumerPool.setCorePoolSize(nextSize);
        logger.info("SCALE: " + before + " -> " + nextSize + " callback threads");
    }

    void logDatabaseSample() {
        if (dbWriter != null) logger.info(dbWriter.sample());
        if (mongo != null) mongo.logPoolStats();
    }

    public void printTimingStats(boolean complete) {
        logger.info("TIMING_SUMMARY_STARTED");
        logger.info(consumerLag.summary());
        if (dbWriter != null) {
            logDatabaseSample();
            logger.info(dbWriter.summary());
            logger.info(dbWriter.timingSummary());
        }
        logger.info(jsonSerialization.summary("JSON_DESERIALIZATION"));
        logger.info(aggregator.verticalTimingSummary());
        logger.info(aggregator.topNTimingSummary());
        logger.info(aggregator.resortLockTimingSummary());
        logger.info("BATCH_ACK_METRICS ackCalls=" + ackCalls.get() + " fallbackChannels=0"
                + " multiAckCalls=" + ackStates.stream().mapToLong(BatchAckState::multiAckCalls).sum()
                + " maxAckBatch=" + ackStates.stream().mapToInt(BatchAckState::maxAckBatch).max().orElse(0)
                + " nackCalls=" + ackStates.stream().mapToLong(BatchAckState::nackCalls).sum()
                + " ackSendFailures=" + ackStates.stream().mapToLong(BatchAckState::sendFailures).sum()
                + " ackGenerations=" + ackStates.stream().mapToLong(BatchAckState::generations).sum()
                + " connectionRecoveries=" + recoveryStarted.get()
                + " staleDeliveries=" + ackStates.stream().mapToLong(BatchAckState::staleDeliveries).sum()
                + " staleCompletions=" + ackStates.stream().mapToLong(BatchAckState::staleCompletions).sum()
                + " tracked=" + ackStates.stream().mapToInt(BatchAckState::tracked).sum()
                + " maxTrackedPerChannel=" + ackStates.stream().mapToInt(BatchAckState::peakTracked).max().orElse(0));
        String status = complete ? "FINAL" : "INCOMPLETE";
        logger.info(String.format("CONSUMER_%s_STATS received=%d consumed=%d " + "processed=%d aggregationFailures=%d",
                status, receivedTotal.get(), consumedTotal.get(), aggregator.getProcessedCount(),
                aggregator.getAggregationFailures()));
        logger.info("TIMING_SUMMARY_COMPLETED");
    }

    @Override
    public void close() throws IOException {
        synchronized (this) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
        }
        logger.info("Starting graceful shutdown");
        boolean autoScalerTerminated = true;
        if (autoScale != null) {
            autoScale.close();
            autoScalerTerminated = autoScale.isTerminated();
            if (!autoScale.isTerminated()) {
                logger.warning("AutoScaler has not terminated");
            }
        }

        boolean drained = consumerTags.size() == RESORT_COUNT && cancelCompleted.size() == RESORT_COUNT;
        for (int i = 0; i < consumerTags.size(); i++) {
            try {
                channels.get(i).basicCancel(consumerTags.get(i));
            } catch (Exception e) {
                drained = false;
                logger.log(Level.WARNING, "Consumer cancel failed", e);
            }
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(SHUTDOWN_TIMEOUT_MS);
        if (drained) {
            for (CountDownLatch latch : cancelCompleted) {
                long remaining = deadline - System.nanoTime();
                try {
                    if (remaining <= 0 || !latch.await(remaining, TimeUnit.NANOSECONDS)) {
                        drained = false;
                        break;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    drained = false;
                    break;
                }
            }
        }
        if (drained) {
            logger.info("Consumer callbacks drained");
        } else {
            logger.warning("Graceful drain incomplete; " + "unacked messages may be redelivered");
        }
        if (dbWriter != null && !dbWriter.stop()) {
            drained = false;
        }

        if (redisProjectionPool != null) {
            redisProjectionPool.shutdown();
            try {
                if (!redisProjectionPool.awaitTermination(30, TimeUnit.SECONDS)) {
                    drained = false;
                    redisProjectionPool.shutdownNow();
                }
            } catch (InterruptedException e) {
                drained = false;
                redisProjectionPool.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        // Later deliveries may still need their predecessor to enqueue their aggregation.
        if (drained) {
            int permits = RESORT_COUNT * prefetchCount;
            try {
                drained = checkpointSlots.tryAcquire(permits, SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                if (drained) checkpointSlots.release(permits);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                drained = false;
            }
        }
        for (ExecutorService pool : aggregationPools) pool.shutdown();
        long aggregationDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(SHUTDOWN_TIMEOUT_MS);
        for (ExecutorService pool : aggregationPools) {
            try {
                long remaining = aggregationDeadline - System.nanoTime();
                if (remaining <= 0 || !pool.awaitTermination(remaining, TimeUnit.NANOSECONDS)) {
                    drained = false;
                    pool.shutdownNow();
                }
            } catch (InterruptedException e) {
                drained = false;
                pool.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        leaderboardScheduler.shutdownNow();
        try {
            if (!leaderboardScheduler.awaitTermination(20, TimeUnit.SECONDS)) {
                drained = false;
                logger.warning("Leaderboard scheduler not terminated");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (drained && projectionState != null && snapshotValid.get()) {
            // Scheduler is stopped and callbacks/writers have drained. Publish final confirmed state.
            publishCheckpoint();
        }
        if (redisBuckets != null) redisBuckets.close();
        if (mongo != null) {
            mongo.close();
        }
        ackScheduler.shutdown();
        try {
            if (!ackScheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                ackScheduler.shutdownNow();
                drained = false;
            }
        } catch (InterruptedException e) {
            ackScheduler.shutdownNow();
            Thread.currentThread().interrupt();
            drained = false;
        }

        if (drained) {
            for (BatchAckState state : ackStates) {
                try {
                    state.flush();
                    if (!state.isDrained()) drained = false;
                } catch (IOException | RuntimeException e) {
                    drained = false;
                    logger.log(Level.WARNING, "Final ACK failed", e);
                }
            }
        }

        for (Channel channel : channels) {
            try {
                if (channel.isOpen()) {
                    if (drained) {
                        channel.close();
                    } else {
                        channel.abort();
                    }
                }
            } catch (Exception e) {
                drained = false;
                logger.log(Level.WARNING, "Channel close failed", e);
                try {
                    channel.abort();
                } catch (Exception ignored) {
                }
            }
        }
        for (Channel monitorChannel : monitorChannels) {
            try {
                monitorChannel.close();
            } catch (Exception e) {
                logger.log(Level.WARNING, "Monitor close failed", e);
                try {
                    monitorChannel.abort();
                } catch (Exception ignored) {
                }
            }
        }
        monitorChannels.clear();
        for (Connection connection : connections) {
            try {
                connection.close();
            } catch (Exception e) {
                logger.log(Level.WARNING, "Connection close failed", e);
                connection.abort();
            }
        }
        connections.clear();
        consumerPool.shutdown();
        boolean terminated = false;
        boolean forcedShutdown = false;
        try {
            terminated = consumerPool.awaitTermination(SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            if (!terminated) {
                forcedShutdown = true;
                logger.warning("Executor timeout; forcing shutdown");
                consumerPool.shutdownNow();
                terminated = consumerPool.awaitTermination(SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException e) {
            forcedShutdown = true;
            consumerPool.shutdownNow();
            Thread.currentThread().interrupt();
        }

        boolean publisherClosed = true;
        if (leaderboardPublisher != null) {
            try {
                leaderboardPublisher.close();
                if (terminated) {
                    leaderboardPublisher = null;
                }
            } catch (Exception e) {
                publisherClosed = false;
                logger.log(Level.SEVERE, "Publisher close failed", e);
            }
        }
        channels.clear();
        consumerTags.clear();
        cancelCompleted.clear();
        started.set(false);
        boolean complete = drained && terminated && !forcedShutdown && publisherClosed && autoScalerTerminated
                && recoveryStarted.get() == recoveryCompleted.get() && !fatalStop.isDone();
        if (!terminated) {
            logger.severe("Consumer executor has not terminated");
        }
        try {
            printTimingStats(complete);
        } catch (RuntimeException e) {
            logger.log(Level.SEVERE, "Timing summary failed", e);
        }
        if (complete) {
            logger.info("Graceful shutdown completed");
        } else {
            logger.warning("Shutdown completed with incomplete drain " + "or unconfirmed executor termination");
        }
    }

    public int getQueuedTasks() {
        return consumerPool.getQueue().size();
    }

    public long getCompletedTasks() {
        return consumerPool.getCompletedTaskCount();
    }

    public int getLargestPoolSize() {
        return consumerPool.getLargestPoolSize();
    }

    public long getWorkerBusyNanos() {
        return workerBusyNanos.sum();
    }

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setPort(5672);
        factory.setUsername(System.getenv().getOrDefault("RABBITMQ_USER", "guest"));
        factory.setPassword(System.getenv().getOrDefault("RABBITMQ_PASSWORD", "guest"));
        factory.setRequestedHeartbeat(30);
        ConsumerPool pool = new ConsumerPool(THREAD_COUNT);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                pool.close();
            } catch (IOException e) {
                e.printStackTrace();
            }}, "consumer-shutdown-hook"));
        try {
            pool.start(factory);
        } catch (Exception e) {
            pool.close();
            throw e;
        }
        String reason = pool.fatalStop.get();
        logger.severe("FATAL_CONSUMER " + reason);
        Runtime.getRuntime().halt(1);
    }

    private void requestRecovery(String reason, Throwable error) {
        snapshotValid.set(false);
        if (fatalStop.complete(reason)) logger.log(Level.SEVERE, reason, error);
    }

    private void setRedisDirty() {
        projectionState.replaceOne(new Document("_id", "redis-buckets"),
                new Document("_id", "redis-buckets").append("ready", false), new ReplaceOptions().upsert(true));
        redisReady = false;
    }

    private synchronized void invalidateRedisBeforeAdmission() {
        if (redisReady) setRedisDirty();
    }

    private void restoreFromMongo() {
        long count = 0;
        List<Document> batch = new ArrayList<>(1000);
        try (MongoCursor<Document> cursor = mongo.getDatabase().getCollection("swipes").find().batchSize(1000).iterator()) {
            while (cursor.hasNext()) {
                Document d = cursor.next();
                aggregator.restore(d);
                count++;
                if (redisBuckets != null && redisBuckets.isValid()) {
                    batch.add(d);
                    if (batch.size() == 1000) {
                        redisBuckets.addBatch(batch);
                        batch.clear();
                        if (count == 1000 || count % 50_000 == 0) redisBuckets.sampleRebuild(count, false);
                    }
                }
            }
        }
        if (redisBuckets != null) {
            redisBuckets.addBatch(batch);
            long seen = redisBuckets.sampleRebuild(count, true);
            if (redisBuckets.healthy()) {
                logger.info("REDIS_REBUILD_COMPLETED mongoDocuments=" + count + " seen=" + seen);
            } else {
                logger.warning("REDIS_STARTUP_REBUILD_INCOMPLETE mongoDocuments=" + count + " seen=" + seen);
            }
        }
        logger.info("AGGREGATOR_RECOVERED persistedUniqueEvents=" + count);
    }

    private void refreshLeaderboards() {
        if (fatalStop.isDone() || closed.get() || !snapshotValid.get()) return;
        if (leaderboardVersion.get() == lastRefreshedVersion &&
                System.currentTimeMillis() - lastRefreshStartedAt < 45_000) return;
        checkpointGate.writeLock().lock();
        boolean drained = false;
        try {
            // At most one bounded prefetch cohort. New callbacks wait outside the gate.
            drained = checkpointSlots.tryAcquire(RESORT_COUNT * prefetchCount, 10, TimeUnit.SECONDS);
            if (drained && snapshotValid.get()) publishCheckpoint();
            else logger.warning("CHECKPOINT_SKIPPED: incomplete or invalid cohort");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (drained) checkpointSlots.release(RESORT_COUNT * prefetchCount);
            checkpointGate.writeLock().unlock();
        }
    }

    // Caller has drained the entire admitted cohort; no new aggregate/raw writes can occur.
    private void publishCheckpoint() {
        if (fatalStop.isDone() || !snapshotValid.get()) return;
        try {
            long version = leaderboardVersion.get();
            Date refreshedAt = new Date();
            MongoCollection<Document> snapshots = mongo.getDatabase().getCollection("resort_leaderboards")
                    .withWriteConcern(WriteConcern.ACKNOWLEDGED.withJournal(true));
            for (Map.Entry<String, TopN> entry : aggregator.getAllLeaderboards().entrySet()) {
                String[] scope = entry.getKey().split(":", 2);
                Document key = new Document("resortID", scope[0]).append("dayID", scope[1]);
                List<Document> leaderboard = new ArrayList<>(100);
                for (SkierNode node : entry.getValue().getRankings())
                    leaderboard.add(new Document("skierID", node.getSkierId()).append("totalVertical", node.getTotalVertical()));
                snapshots.replaceOne(new Document("_id", key), new Document("_id", key)
                                .append("leaderboard", leaderboard).append("refreshedAt", refreshedAt)
                                .append("version", version), new ReplaceOptions().upsert(true));
            }
            if (redisBuckets != null && redisBuckets.healthy()) {
                projectionState.replaceOne(new Document("_id", "redis-buckets"), new Document("_id", "redis-buckets")
                        .append("ready", true).append("token", UUID.randomUUID().toString())
                        .append("namespace", redisBuckets.namespace).append("runId", redisBuckets.runId)
                        .append("evictedKeys", redisBuckets.evictedKeys)
                        .append("publishedAt", refreshedAt)
                        .append("earliestMs", redisBuckets.earliest()).append("latestMs", redisBuckets.latest()),
                        new ReplaceOptions().upsert(true));
                redisReady = true;
            } else if (redisBuckets != null) {
                setRedisDirty();
                logger.warning("REDIS_BUCKETS_UNAVAILABLE: Mongo fallback; rebuild on restart");
            }
            lastRefreshedVersion = version;
            lastRefreshStartedAt = System.currentTimeMillis();
            logger.info("LEADERBOARD_REFRESH_COMPLETED version=" + version);
        } catch (RuntimeException e) {
            logger.log(Level.WARNING, "Checkpoint publication failed", e);
            // Never leave readiness true after an uncertain marker write.
            try { setRedisDirty(); } catch (RuntimeException dirtyError) {
                // Admission cannot safely continue if the marker outcome is unknown.
                fatalStop.complete("Cannot invalidate uncertain checkpoint");
                redisReady = true; // next admission must invalidate before any raw write
            }
        }
    }

    public void logQueueStats() {
        if (redisProjectionPool != null) {
            logger.info("REDIS_PROJECTION queueDepth=" + redisProjectionPool.getQueue().size()
                    + " active=" + redisProjectionPool.getActiveCount()
                    + " completedBatches=" + redisProjectionPool.getCompletedTaskCount()
                    + " | " + redisProjectionQueueWait.summary("REDIS_QUEUE_WAIT")
                    + " | " + redisProjectionBatchTime.summary("REDIS_BATCH"));
        }
        int total = 0;
        int max = 0;

        for (ThreadPoolExecutor executor : aggregationPools) {
            int size = executor.getQueue().size();
            total += size;
            max = Math.max(max, size);
        }

        logger.info("EXECUTOR_QUEUES callback=" + consumerPool.getQueue().size()
                + " callbackCapacity=" + RESORT_COUNT * prefetchCount
                + " aggregationTotal=" + total + " aggregationMax=" + max
                + " aggregationCapacityPerResort=" + prefetchCount + " callbackRejected="
                + rejectedCallbacks.sum() + " aggregationRejected=" + rejectedAggregations.sum());
    }

}
