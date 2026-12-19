import com.mongodb.MongoException;
import com.mongodb.MongoBulkWriteException;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCollection;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.bulk.BulkWriteUpsert;
import java.util.function.Function;
import com.mongodb.client.model.*;
import model.QueueMessage;
import org.bson.Document;
import org.bson.types.Binary;
import util.SwipeBson;
import util.TimeMetric;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;

final class MongoBatchWriter {

    private static final Logger logger = Logger.getLogger(MongoBatchWriter.class.getName());
    // EXPERIMENT: -Dskitrak.writeMode=insert uses insertMany(ordered=false); duplicate keys (11000) are
    // treated as already-persisted events, exactly like matched upserts. Default stays upsert.
    private static final boolean INSERT_MODE = "insert".equalsIgnoreCase(System.getProperty("skitrak.writeMode", "upsert"));
    private final MongoCollection<Document> collection;
    private final java.util.function.Consumer<Throwable> databaseUnavailable;
    private final int batchSize, flushMs;
    private final Function<List<Document>, CompletableFuture<Void>> committedBatch;
    private final BlockingQueue<Pending> queue;
    private final int bufferCapacity;
    private final ExecutorService writer;
    private final ExecutorService collector;
    private final BlockingQueue<List<Pending>> batches;
    private final int batchQueueCapacity;
    private final AtomicLong sampledPeakQueuedBatches = new AtomicLong();
    private volatile boolean collectorDone;
    private volatile boolean workerFailed;
    private final TimeMetric latency = new TimeMetric();
    private long persisted;
    private volatile boolean accepting = true;
    private long firstWriteNs, lastWriteNs, successfulBatches, maxBatch;

    private long openUntilNs;
    private boolean circuitOpen;
    private long circuitGeneration;

    private static final class Pending {
        final WriteModel<Document> operation;
        final Document document;
        final CompletableFuture<Void> done = new CompletableFuture<>();

        Pending(QueueMessage s, Date timestamp) {
            Document d = new Document("_id", SwipeBson.eventId(s.getEventID()))
                    .append("skierID", SwipeBson.numericId(s.getSkierID()))
                    .append("resortID", SwipeBson.numericId(s.getResortID()))
                    .append("dayID", SwipeBson.numericId(s.getDayID()))
                    .append("liftID", SwipeBson.numericId(s.getLiftID())).append("vertical", s.getVertical())
                    .append("time", s.getTime()).append("timestamp", timestamp).append("serverId", s.getServerID());

            document = d;
            operation = INSERT_MODE ? new InsertOneModel<>(d)
                    : new UpdateOneModel<>(Filters.eq("_id", d.get("_id")), new Document("$setOnInsert", d),
                    new UpdateOptions().upsert(true));
        }
    }

    public MongoBatchWriter(MongoCollection<Document> collection, int batchSize, int flushMs, int capacity) {
        this(collection, batchSize, flushMs, capacity, 1);
    }

    public MongoBatchWriter(MongoCollection<Document> collection, int batchSize, int flushMs, int capacity,
                            int writerThreads) {
        this(collection, batchSize, flushMs, capacity, writerThreads, docs -> CompletableFuture.completedFuture(null));
    }

    public MongoBatchWriter(MongoCollection<Document> collection, int batchSize, int flushMs, int capacity,
                            int writerThreads, Function<List<Document>, CompletableFuture<Void>> committedBatch) {
        this(collection, batchSize, flushMs, capacity, writerThreads, committedBatch, null);
    }

    MongoBatchWriter(MongoCollection<Document> collection, int batchSize, int flushMs, int capacity,
                     int writerThreads, Function<List<Document>, CompletableFuture<Void>> committedBatch,
                     java.util.function.Consumer<Throwable> databaseUnavailable) {
        this.databaseUnavailable = databaseUnavailable;
        this.committedBatch = Objects.requireNonNull(committedBatch);
        if (writerThreads < 1 || writerThreads > 4) {
            throw new IllegalArgumentException("DB writer thread count must be between 1 and 4");
        }
        if (batchSize < 1 || batchSize > 5000 || flushMs < 1 || flushMs > 1000 || capacity < batchSize) {
            throw new IllegalArgumentException("Invalid DB batch settings");
        }

        this.collection = collection.withWriteConcern(WriteConcern.ACKNOWLEDGED.withJournal(true));
        this.batchSize = batchSize;
        this.flushMs = flushMs;

        this.bufferCapacity = capacity;
        this.queue = new ArrayBlockingQueue<>(capacity);
        batchQueueCapacity = writerThreads;
        batches = new ArrayBlockingQueue<>(writerThreads);
        collector = Executors.newSingleThreadExecutor();
        this.writer = Executors.newFixedThreadPool(writerThreads);
        for (int i = 0; i < writerThreads; i++) {
            writer.execute(this::runWriter);
        }
        collector.execute(this::collectBatches);
        logger.info("DB_PIPELINE_CONFIG collectorThreads=1 writerThreads=" + writerThreads
                + " batchQueueCapacity=" + batchQueueCapacity);
    }

    public synchronized CompletableFuture<Void> submit(QueueMessage swipe, Date timestamp) {
        if (!accepting) {
            return CompletableFuture.failedFuture(new IllegalStateException("DB writer stopped"));
        }

        try {
            Pending p = new Pending(swipe, timestamp);
            if (!queue.offer(p)) {
                return CompletableFuture.failedFuture(new IllegalStateException("DB buffer full"));
            }
            return p.done;

        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private void collectBatches() {
        List<Pending> batch = new ArrayList<>(batchSize);
        try {
            while (accepting || !queue.isEmpty()) {
                Pending first = queue.poll(flushMs, TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }
                batch.add(first);
                long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(flushMs);
                while (batch.size() < batchSize) {
                    queue.drainTo(batch, batchSize - batch.size());
                    if (batch.size() == batchSize || !accepting) {
                        break;
                    }
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        break;
                    }
                    Pending next = queue.poll(remaining, TimeUnit.NANOSECONDS);
                    if (next == null) {
                        break;
                    }
                    batch.add(next);
                }
                batches.put(batch);
                batch = new ArrayList<>(batchSize);
                sampledPeakQueuedBatches.accumulateAndGet(batches.size(), Math::max);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            abortWorker(batch, e);
        } catch (RuntimeException | Error e) {
            abortWorker(batch, e);
            throw e;
        } finally {
            collectorDone = true;
            if (workerFailed) {
                List<Pending> queued;
                while ((queued = batches.poll()) != null) fail(queued, new IllegalStateException("DB pipeline stopped"));
            }
        }
    }

    private void runWriter() {
        List<Pending> batch = null;
        try {
            while (!collectorDone || !batches.isEmpty()) {
                batch = batches.poll(50, TimeUnit.MILLISECONDS);
                if (batch == null) continue;
                if (workerFailed) {
                    fail(batch, new IllegalStateException("DB pipeline stopped"));
                } else {
                    writeBatch(batch);
                }
                batch = null;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            abortWorker(batch, e);
        } catch (RuntimeException | Error e) {
            abortWorker(batch, e);
            throw e;
        }
    }

    private void abortWorker(List<Pending> batch, Throwable error) {
        synchronized (this) {
            accepting = false;
            workerFailed = true;
        }
        collector.shutdownNow();
        writer.shutdownNow();
        if (batch != null) fail(batch, error);
        List<Pending> queued;
        while ((queued = batches.poll()) != null) fail(queued, error);
        Pending pending;
        while ((pending = queue.poll()) != null) {
            pending.done.completeExceptionally(error);
        }
    }

    private synchronized long admitBatch() {
        if (circuitOpen && System.nanoTime() - openUntilNs < 0) return -1;
        return circuitGeneration;
    }

    private synchronized long recordStart() {
        long start = System.nanoTime();
        if (firstWriteNs == 0) firstWriteNs = start;
        return start;
    }

    private synchronized void recordSuccess(long start, long end, int size, long generation) {
        latency.record(start, end);
        successfulBatches++;
        maxBatch = Math.max(maxBatch, size);
        persisted += size;
        if (lastWriteNs == 0 || end > lastWriteNs) lastWriteNs = end;
        if (generation == circuitGeneration) circuitOpen = false;
    }

    private synchronized void openCircuit(long generation, MongoException error) {
        if (generation != circuitGeneration) return;
        circuitGeneration++;
        circuitOpen = true;
        openUntilNs = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        logger.warning("DB circuit open: " + error.getMessage());
    }

    private void writeBatch(List<Pending> batch) throws InterruptedException {
        long generation = admitBatch();
        if (generation < 0) {
            IllegalStateException error = new IllegalStateException("DB circuit open");
            if (databaseUnavailable != null) databaseUnavailable.accept(error);
            fail(batch, error);
            return;
        }
        List<WriteModel<Document>> ops = new ArrayList<>(batch.size());
        for (Pending p : batch) {
            ops.add(p.operation);
        }
        long start = recordStart();

        for (int attempt = 0; ; attempt++) {
            try {
                Set<Integer> inserted = new HashSet<>();
                if (INSERT_MODE) {
                    for (int i = 0; i < batch.size(); i++) inserted.add(i);
                    try {
                        collection.bulkWrite(ops, new BulkWriteOptions().ordered(false));
                    } catch (MongoBulkWriteException e) {
                        for (BulkWriteError err : e.getWriteErrors()) {
                            if (err.getCode() != 11000) throw e;
                            inserted.remove(err.getIndex());
                        }
                    }
                } else {
                    BulkWriteResult result = collection.bulkWrite(ops, new BulkWriteOptions().ordered(false));
                    for (BulkWriteUpsert u : result.getUpserts()) inserted.add(u.getIndex());
                }
                List<Pending> valid = new ArrayList<>(batch.size());
                List<Document> documents = canonicalDocuments(batch, inserted, valid);
                recordSuccess(start, System.nanoTime(), valid.size(), generation);
                if (valid.isEmpty()) return;
                // Projection uses canonical persisted timestamps, including matched upserts and retries.
                // Do not retry raw writes for projection errors; fail the completion instead.
                try {
                    committedBatch.apply(documents).whenComplete((ignored, projectionError) -> {
                        if (projectionError != null) fail(valid, projectionError);
                        else for (Pending p : valid) p.done.complete(null);
                    });
                } catch (RuntimeException projectionError) {
                    fail(valid, projectionError);
                }
                return;
            } catch (MongoException e) {
                if (attempt == 3 || (databaseUnavailable != null && isConnectivityFailure(e))) {
                    openCircuit(generation, e);
                    if (databaseUnavailable != null) databaseUnavailable.accept(e);
                    fail(batch, e);
                    return;
                }
                Thread.sleep(100L << attempt);
            } catch (RuntimeException e) {
                fail(batch, e);
                return;
            }
        }
    }

    static boolean isConnectivityFailure(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof com.mongodb.MongoSocketException || t instanceof com.mongodb.MongoTimeoutException
                    || t instanceof com.mongodb.MongoNotPrimaryException || t instanceof com.mongodb.MongoNodeIsRecoveringException
                    || t instanceof com.mongodb.MongoExecutionTimeoutException) return true;
            if (t == t.getCause()) break;
        }
        return false;
    }

    private List<Document> canonicalDocuments(List<Pending> batch, Set<Integer> inserted, List<Pending> valid) {
        Set<Binary> existingIds = new HashSet<>();
        for (int i = 0; i < batch.size(); i++) if (!inserted.contains(i))
            existingIds.add(batch.get(i).document.get("_id", Binary.class));
        Map<Binary, Document> existing = new HashMap<>();
        if (!existingIds.isEmpty()) {
            // A retry can match an insert whose first acknowledgement was lost. Force a real
            // journal-confirmed metadata write on those documents before using their contents.
            // Domain fields stay immutable; this is not another event or vertical increment.
            long matched = collection.updateMany(Filters.in("_id", existingIds),
                    Updates.set("_confirmedWrite", UUID.randomUUID().toString())).getMatchedCount();
            if (matched != existingIds.size()) throw new IllegalStateException("Matched swipes disappeared");
            for (Document d : collection.find(Filters.in("_id", existingIds))) existing.put(d.get("_id", Binary.class), d);
        }
        List<Document> docs = new ArrayList<>(batch.size());
        deliveries: for (int i = 0; i < batch.size(); i++) {
            Document incoming = batch.get(i).document;
            Document canonical = inserted.contains(i) ? incoming : existing.get(incoming.get("_id", Binary.class));
            if (canonical == null) throw new IllegalStateException("Persisted swipe missing");
            for (String key : Arrays.asList("resortID", "dayID", "skierID", "vertical", "liftID", "time")) {
                if (!canonical.containsKey(key) || !(canonical.get(key) instanceof Integer))
                    throw new IllegalStateException("Invalid stored swipe field: " + key);
                if (!Objects.equals(canonical.get(key), incoming.get(key))) {
                    batch.get(i).done.completeExceptionally(new EventPayloadConflictException(
                            SwipeBson.uuid(incoming).toString(), key));
                    continue deliveries;
                }
            }
            valid.add(batch.get(i));
            docs.add(canonical);
        }
        return docs;
    }

    private static void fail(List<Pending> batch, Throwable error) {
        for (Pending p : batch) {
            p.done.completeExceptionally(error);
        }
    }

    public boolean stop() {
        synchronized (this) {
            accepting = false;
        }
        collector.shutdown();
        writer.shutdown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        try {
            if (collector.awaitTermination(30, TimeUnit.SECONDS)
                    && writer.awaitTermination(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                return !workerFailed;
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        abortWorker(null, new IllegalStateException("DB pipeline shutdown incomplete"));
        return false;
    }

    public synchronized String sample() {
        int depth = queue.size();
        int queued = batches.size();
        return String.format(Locale.ROOT, "DB_WRITER_SAMPLE ts=%d persistedDeliveries=%d batches=%d "
                        + "bufferDepth=%d bufferCapacity=%d bufferUtilization=%.6f "
                        + "batchQueueDepth=%d batchQueueCapacity=%d batchQueueUtilization=%.6f",
                System.currentTimeMillis(), persisted, successfulBatches, depth, bufferCapacity,
                (double) depth / bufferCapacity, queued, batchQueueCapacity, (double) queued / batchQueueCapacity);
    }

    public synchronized String summary() {
        long n = persisted;
        long elapsed = lastWriteNs - firstWriteNs;
        double rate = elapsed > 0 ? n * 1_000_000_000.0 / elapsed : 0;
        return String.format(Locale.US, "DB_WRITE_METRICS persistedDeliveries=%d "
                        + "writeThroughput=%.2f events/s " + "batches=%d meanBatch=%.2f " + "maxBatch=%d bufferDepth=%d "
                        + "batchQueueDepth=%d batchQueueCapacity=%d sampledPeakQueuedBatches=%d",
                n, rate, successfulBatches, successfulBatches == 0 ? 0.0 : (double) n / successfulBatches,
                maxBatch, queue.size(), batches.size(), batchQueueCapacity, sampledPeakQueuedBatches.get());
    }

    public String timingSummary() {
        return latency.summary("DB_BATCH_WRITE");
    }
}
