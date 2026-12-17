import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import util.Redis;

import java.time.Clock;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

public final class Reader {
    private final SwipeQueries raw;
    private final MongoCollection<Document> snapshots;
    private final Clock clock;
    private final Instant start, end;
    private final Document id;
    private final int topN;
    private final boolean enabled;
    private final Document sources = new Document();
    private String generation;
    private final boolean singleSnapshot;
    private boolean snapshotLoaded;
    private Document requestSnapshot;
    private Redis redis;
    private RedisWindow buckets;
    private MongoDatabase bucketDb;
    private boolean bucketMode, bucketAttempted;
    private RedisWindow.Result bucketResult;

    public void enableBuckets(RedisWindow buckets, MongoDatabase db) {
        this.buckets = buckets; this.bucketDb = db; this.bucketMode = true;
        cacheStatus = "bucket_pending";
    }

    private RedisWindow.Result bucketWindow() {
        if (!bucketMode) return null;
        if (!bucketAttempted) {
            bucketAttempted = true;
            try { if (buckets != null) bucketResult = buckets.read(bucketDb, raw, start, end, topN); }
            catch (RuntimeException e) {
                cacheStatus = "bucket_error";

                java.util.logging.Logger
                        .getLogger(Reader.class.getName())
                        .log(
                                java.util.logging.Level.WARNING,
                                "Redis bucket read failed; using MongoDB fallback",
                                e
                        );
            }
            if (bucketResult != null) cacheStatus = "bucket_hit";
            else if (!"bucket_error".equals(cacheStatus)) cacheStatus = "bucket_unavailable";
        }
        return bucketResult;
    }

    private void bucketSource(String field, RedisWindow.Result r) {
        sources.append(field, new Document("source", "redis_buckets").append("generation", r.token));
    }
    private String snapshotSource = "materialized";
    private String cacheStatus = "not_requested";
    private int snapshotMetadataReads;
    private int snapshotDocumentReads;
    private int redisGetAttempts;
    private int redisPutAttempts;

    public Reader(SwipeQueries raw,
                  MongoCollection<Document> snapshots,
                  Clock clock, Instant start, Instant end,
                  int topN, boolean enabled) {

        this(raw, snapshots, clock, start, end,
                topN, enabled, false);
    }

    public Reader(SwipeQueries raw, MongoCollection<Document> snapshots, Clock clock, Instant start, Instant end,
            int topN, boolean enabled, boolean singleSnapshot) {
        if (topN < 1 || topN > MaterializedAnalytics.MAX_TOP_N) {
            throw new IllegalArgumentException("Invalid topN");
        }
        this.raw = raw;
        this.snapshots = snapshots;
        this.clock = clock;
        this.start = start;
        this.end = end;
        this.topN = topN;
        this.enabled = enabled && Date.from(start).before(Date.from(end));
        this.id = this.enabled ? MaterializedAnalytics.key(start, end) : null;
        this.singleSnapshot = singleSnapshot;
    }

    public void enableRedis(Redis redis) {
        enableRedis(redis, redis != null);
    }

    public void enableRedis(Redis redis, boolean configured) {
        this.redis = redis;

        this.cacheStatus = !enabled ? "bypass"
                : redis == null
                ? (configured ? "unavailable" : "disabled")
                : "pending";
    }

    public String cacheStatus() {
        return cacheStatus;
    }

    public Document cacheReadStats() {
        return new Document(
                "snapshotMetadataReads", snapshotMetadataReads)
                .append("snapshotDocumentReads", snapshotDocumentReads)
                .append("redisGetAttempts", redisGetAttempts)
                .append("redisPutAttempts", redisPutAttempts);
    }

    private String cacheKey(String generation) {
        return "skitrak:analytics:v2:"
                + start.toEpochMilli() + ":"
                + end.toEpochMilli() + ":"
                + generation;
    }

    private <T> T resolve(String field, Function<Document, T> extract, Supplier<T> fallback) {
        if (enabled) {
            Document found;

            if (singleSnapshot) {
                found = loadSnapshot();

            } else {
                Document filter =
                        MaterializedAnalytics.validFilter(
                                id, clock.instant());

                if (generation != null) {
                    filter.append("generation", generation);
                }

                snapshotDocumentReads++;

                found = snapshots.find(filter)
                        .projection(new Document("_id", 0)
                                .append(field, 1)
                                .append("computedFrom", 1)
                                .append("publishedAt", 1)
                                .append("expiresAt", 1)
                                .append("generation", 1))
                        .maxTime(2, TimeUnit.SECONDS)
                        .first();
            }
            if (found != null && found.containsKey(field) && found.getString("generation") != null) {
                T result = extract.apply(found);
                generation = found.getString("generation");
                sources.append(field, new Document("source", snapshotSource)
                        .append("generation", generation).append("computedFrom", found.getDate("computedFrom"))
                        .append("publishedAt", found.getDate("publishedAt"))
                        .append("expiresAt", found.getDate("expiresAt")));
                return result;
            }
        }

        String reason = enabled ? "snapshot_missing_expired_or_changed" : "raw_mode_or_submillisecond_window";
        if (bucketMode) reason = bucketResult == null ? cacheStatus : "bucket_field_unavailable";
        sources.append(field, new Document("source", "raw").append("reason", reason));
        return fallback.get();
    }

    public Document sources() {
        return new Document(sources);
    }

    public long activeSkiers() {
        RedisWindow.Result r = bucketWindow();
        if (r != null) { bucketSource("activeSkiers", r); return r.active; }
        return resolve("activeSkiers", d -> ((Number) d.get("activeSkiers")).longValue(),
                () -> raw.activeSkiers(start, end));
    }

    public List<Document> swipeRate(String unit) {
        if (!"second".equals(unit) && !"minute".equals(unit)) {
            throw new IllegalArgumentException("Invalid bucket unit");
        }
        String field = "second".equals(unit) ? "swipesPerSecond" : "swipesPerMinute";
        RedisWindow.Result r = bucketWindow();
        if (r != null && r.analytics != null) {
            bucketSource(field, r);
            return "second".equals(unit) ? r.analytics.seconds : r.analytics.minutes;
        }
        return resolve(field, d -> d.getList(field, Document.class), () -> raw.swipeRate(start, end, unit));
    }

    public List<Document> mostActiveSkiers() {
        RedisWindow.Result r = bucketWindow();
        if (r != null) { bucketSource("mostActiveSkiers", r); return r.rankings; }
        return resolve("mostActiveSkiers", d -> MaterializedAnalytics.prefix(
                d.getList("mostActiveSkiers", Document.class), topN),
                () -> raw.mostActiveSkiers(start, end, topN));
    }

    public List<Document> mostActiveResorts() {
        RedisWindow.Result r = bucketWindow();
        if (r != null && r.analytics != null) {
            bucketSource("mostActiveResorts", r);
            return r.analytics.resorts;
        }
        return resolve("mostActiveResorts", d -> MaterializedAnalytics.prefix(
                d.getList("mostActiveResorts", Document.class), topN),
                () -> raw.mostActiveResorts(start, end, topN));
    }

    public List<Document> participationPatterns() {
        RedisWindow.Result r = bucketWindow();
        if (r != null && r.analytics != null && r.analytics.participation != null) {
            bucketSource("participationPatterns", r);
            return r.analytics.participation;
        }
        return resolve("participationPatterns", d -> d.getList("participationPatterns", Document.class),
                () -> raw.participationPatterns(start, end));
    }

    private Document loadSnapshot() {
        if (snapshotLoaded) {
            return requestSnapshot;
        }

        snapshotLoaded = true;

        boolean canFill = redis != null && !redis.coolingDown();

        if (redis != null && !canFill) {
            cacheStatus = "cooldown";
        }

        if (canFill) {
            Document meta = redis.metadata(
                    "skitrak:analytics:v2:"
                            + start.toEpochMilli() + ":"
                            + end.toEpochMilli(),
                    () -> {
                        snapshotMetadataReads++;

                        return snapshots.find(
                                        MaterializedAnalytics.validFilter(
                                                id, clock.instant()))
                                .projection(new Document("generation", 1)
                                        .append("computedFrom", 1)
                                        .append("publishedAt", 1)
                                        .append("expiresAt", 1))
                                .maxTime(2, TimeUnit.SECONDS)
                                .first();
                    });

            if (meta == null) {
                cacheStatus = "snapshot_missing";
                return null;
            }

            if (validMetadata(meta)) {
                try {
                    redisGetAttempts++;

                    Document cached = redis.get(cacheKey(meta.getString("generation")));

                    if (validSnapshot(cached) && sameMetadata(meta, cached)) {

                        requestSnapshot = cached;
                        snapshotSource = "redis";
                        cacheStatus = "hit";

                        return requestSnapshot;
                    }

                    cacheStatus = "miss";

                } catch (Redis.CircuitOpenException e) {
                    cacheStatus = "cooldown";
                    canFill = false;

                } catch (RuntimeException e) {
                    cacheStatus = "error";
                    canFill = false;
                }

            } else {
                cacheStatus = "invalid_metadata";
                canFill = false;
            }
        }

        // 2. MongoDB fallback
        snapshotDocumentReads++;
        Document found = snapshots.find(MaterializedAnalytics.validFilter(id, clock.instant()))
                .maxTime(2, TimeUnit.SECONDS).first();

        if (!validSnapshot(found)) {
            return null;
        }

        requestSnapshot = found;
        snapshotSource = "materialized";


        // 3. Populate Redis
        if (canFill) {
            long remainingMs = found.getDate("expiresAt").getTime() - clock.instant().toEpochMilli();
            long ttlMs = Math.min(redis.ttlMillis(), remainingMs);

            if (ttlMs > 0) {
                try {
                    redisPutAttempts++;
                    if (!redis.put(cacheKey(found.getString("generation")), found, ttlMs)) {
                        cacheStatus = "too_large";
                    }
                } catch (RuntimeException e) {
                    cacheStatus = "fill_error";
                }
            }
        }

        return requestSnapshot;

    }

    private boolean validMetadata(Document d) {
        if (d == null || !id.equals(d.get("_id"))) {
            return false;
        }

        if (!(d.get("generation") instanceof String) || d.getString("generation").isBlank()) {
            return false;
        }

        if (!(d.get("expiresAt") instanceof Date) || !(d.get("computedFrom") instanceof Date)
                || !(d.get("publishedAt") instanceof Date)) {
            return false;
        }

        Date now = Date.from(clock.instant());

        Date computed = d.getDate("computedFrom");
        Date published = d.getDate("publishedAt");
        Date expires = d.getDate("expiresAt");

        return expires.after(now) && !computed.after(now) && !computed.after(published) && published.before(expires);
    }

    private boolean sameMetadata(
            Document meta, Document cached) {

        return meta.getString("generation").equals(cached.getString("generation"))
                && meta.getDate("computedFrom").equals(cached.getDate("computedFrom"))
                && meta.getDate("publishedAt").equals(cached.getDate("publishedAt"))
                && meta.getDate("expiresAt").equals(cached.getDate("expiresAt"));
    }

    private boolean validSnapshot(Document d) {
        if (!validMetadata(d)) return false;
        if (!(d.get("activeSkiers") instanceof Number) || ((Number) d.get("activeSkiers")).longValue() < 0) {
            return false;
        }

        for (String field : List.of("swipesPerSecond", "swipesPerMinute", "mostActiveSkiers", "mostActiveResorts",
                "participationPatterns")) {
            if (!(d.get(field) instanceof List<?>)) {
                return false;
            }
            for (Object row : (List<?>) d.get(field)) {
                if (!(row instanceof Document) || !validRow(field, (Document) row)) {
                    return false;
                }
            }
        }

        return true;
    }

    static boolean validRow(String field, Document row) {
        switch (field) {
            case "swipesPerSecond":
            case "swipesPerMinute":
                return row.get("bucket") instanceof String
                        && row.get("swipes") instanceof Number;

            case "mostActiveSkiers":
                return row.get("skierID") instanceof String
                        && row.get("totalVertical") instanceof Number;

            case "mostActiveResorts":
                return row.get("resortID") instanceof String
                        && row.get("totalSwipes") instanceof Number;

            case "participationPatterns":
                return row.get("resortID") instanceof String
                        && row.get("dayID") instanceof String
                        && row.get("hour") instanceof Number
                        && row.get("uniqueSkiers") instanceof Number
                        && row.get("totalSwipes") instanceof Number;

            default:
                return false;
        }
    }
}
