import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.UpdateOptions;
import org.bson.Document;
import util.Redis;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.concurrent.*;
import java.util.logging.*;

final class DashboardSnapshots implements AutoCloseable {
    interface Loader { Document load(Instant start, Instant end); }
    static final int TOP_N = 10, MAX_BYTES = 1024 * 1024;
    static final long WINDOW_MS = 300_000;
    private static final Logger LOG = Logger.getLogger(DashboardSnapshots.class.getName());
    private static final String SHARED_ID = "dashboard-snapshot-v1";
    // Six raw queries each have a 15s server-side limit. Recover abandoned refreshes after three minutes.
    private static final long LEASE_MS = TimeUnit.MINUTES.toMillis(3);
    private final Supplier<MongoCollection<Document>> sharedState;
    private final Loader loader;
    private final Redis redis;
    private final Path file;
    private final String key;
    private final Clock clock;
    private final long maxAge, ttl;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private volatile Document live;

    DashboardSnapshots(Loader loader, Supplier<MongoCollection<Document>> sharedState, Redis redis, Path file, String node, Clock clock, long maxAge, long ttl) {
        this.loader = loader;
        this.sharedState = sharedState;
        this.redis = redis;
        this.file = file;
        this.key = "skitrak:dashboard:v1:" + node;
        this.clock = clock;
        this.maxAge = maxAge;
        this.ttl = ttl;
    }

    static long seconds(String name, int fallback) {
        long value = Long.parseLong(System.getenv().getOrDefault(name, Integer.toString(fallback)));
        if (value < 1) throw new IllegalArgumentException(name);
        return Math.multiplyExact(value, 1000);
    }

    void start(long interval) {
        scheduler.scheduleWithFixedDelay(() -> refresh(interval), 0, interval, TimeUnit.MILLISECONDS);
    }

    private Document sharedSnapshot(long interval) {
        MongoCollection<Document> state = sharedState.get();
        Document id = new Document("_id", SHARED_ID);
        Document current = state.find(id).first();
        Instant end = Instant.ofEpochMilli(clock.millis());
        if (current != null && current.getDate("nextRefresh").after(Date.from(end))) {
            return current.get("snapshot", Document.class);
        }

        // Compare-and-set on the observed revision. Only the winner runs the raw queries.
        Document claim = new Document(id).append("revision", current == null ? null : current.getString("revision"));
        String owner = UUID.randomUUID().toString();
        Document lease = new Document("revision", owner).append("nextRefresh", Date.from(end.plusMillis(LEASE_MS)));
        try {
            var result = state.updateOne(claim, new Document("$set", lease), new UpdateOptions().upsert(current == null));
            if (result.getMatchedCount() == 0 && result.getUpsertedId() == null) return current.get("snapshot", Document.class);
        } catch (MongoWriteException e) {
            if (e.getCode() == 11000 && current == null) return null; // another node won initial creation
            throw e;
        }

        Document owned = new Document(id).append("revision", owner);
        try {
            Instant start = end.minusMillis(WINDOW_MS);
            Document snapshot = new Document("schemaVersion", 1).append("generatedAtMs", end.toEpochMilli())
                    .append("startTime", start.toString()).append("endTime", end.toString()).append("topN", TOP_N)
                    .append("data", loader.load(start, end));
            if (!valid(snapshot) || snapshot.toJson().getBytes(StandardCharsets.UTF_8).length > MAX_BYTES)
                throw new IllegalStateException("Invalid dashboard snapshot");

            Document publication = new Document("snapshot", snapshot)
                    .append("nextRefresh", Date.from(clock.instant().plusMillis(interval)))
                    .append("revision", UUID.randomUUID().toString());
            return state.updateOne(owned, new Document("$set", publication)).getMatchedCount() == 1 ? snapshot : null;
        } catch (RuntimeException e) {
            state.updateOne(owned, new Document("$set", new Document("nextRefresh", Date.from(clock.instant().plusMillis(interval)))));
            throw e;
        }
    }

    void refresh(long interval) {
        try {
            Document snapshot = sharedSnapshot(interval);
            if (!valid(snapshot) || (live != null && live.get("generatedAtMs").equals(snapshot.get("generatedAtMs")))) return;
            byte[] bytes = snapshot.toJson().getBytes(StandardCharsets.UTF_8);
            if (bytes.length > MAX_BYTES) throw new IllegalStateException("Oversized dashboard snapshot");
            live = snapshot;
            if (redis != null) {
                try { redis.put(key, snapshot, ttl); }
                catch (RuntimeException e) { LOG.log(Level.WARNING, "Dashboard Redis write failed", e); }
            }
            try {
                Files.createDirectories(file.getParent());
                Path tmp = Files.createTempFile(file.getParent(), ".dashboard-", ".tmp");
                try {
                    Files.write(tmp, bytes);
                    Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                } finally { Files.deleteIfExists(tmp); }
            } catch (IOException e) { LOG.log(Level.WARNING, "Dashboard file write failed", e); }
        } catch (RuntimeException e) {
            live = null;
            LOG.log(Level.WARNING, "Dashboard refresh failed", e);
        }
    }

    private boolean valid(Document d) {
        try {
            if (d == null || !Integer.valueOf(1).equals(d.get("schemaVersion")) || !Integer.valueOf(TOP_N).equals(d.get("topN"))) return false;
            long generated = ((Number)d.get("generatedAtMs")).longValue();
            long age = Math.subtractExact(clock.millis(), generated);
            Instant end = Instant.ofEpochMilli(generated);
            if (age < 0 || age >= maxAge || !end.toString().equals(d.get("endTime"))
                    || !end.minusMillis(WINDOW_MS).toString().equals(d.get("startTime"))) return false;
            Document data = d.get("data", Document.class);
            if (!(data.get("activeSkiers") instanceof Number) || ((Number)data.get("activeSkiers")).longValue() < 0) return false;
            for (String field : List.of("swipesPerSecond", "swipesPerMinute", "mostActiveSkiers", "mostActiveResorts", "participationPatterns")) {
                for (Document row : data.getList(field, Document.class)) {
                    if (!Reader.validRow(field, row)) return false;
                }
            }
            return true;
        } catch (RuntimeException e) { return false; }
    }

    static final class Result {
        final String source;
        final Document snapshot;
        Result(String source, Document snapshot) { this.source = source; this.snapshot = snapshot; }
    }

    Result read(boolean online) {
        Document snapshot = live;
        if (online && valid(snapshot)) return new Result("materialized", snapshot);
        if (redis != null) {
            try {
                snapshot = redis.get(key);
                if (valid(snapshot)) return new Result("redis-fallback", snapshot);
            } catch (RuntimeException ignored) { /* continue to disk */ }
        }
        try (java.io.InputStream in = Files.newInputStream(file)) {
            byte[] bytes = in.readNBytes(MAX_BYTES + 1);
            if (bytes.length <= MAX_BYTES) {
                snapshot = Document.parse(new String(bytes, StandardCharsets.UTF_8));
                if (valid(snapshot)) return new Result("local-snapshot", snapshot);
            }
        } catch (IOException | RuntimeException ignored) { /* unavailable */ }
        return new Result("unavailable", null);
    }

    public void close() {
        scheduler.shutdownNow();
        try {
            scheduler.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        if (redis != null) redis.close();
    }
}
