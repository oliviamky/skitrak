import com.mongodb.client.MongoDatabase;
import org.bson.Document;

import java.time.Instant;
import java.util.List;


public final class Reader {
    public static final int MAX_TOP_N = 100;

    private final SwipeQueries raw;
    private final Instant start, end;
    private final int topN;
    private final Document sources = new Document();
    private RedisWindow buckets;
    private MongoDatabase bucketDb;
    private boolean bucketMode, bucketAttempted;
    private RedisWindow.Result bucketResult;
    private String cacheStatus = "not_requested";

    public Reader(SwipeQueries raw, Instant start, Instant end, int topN) {
        if (topN < 1 || topN > MAX_TOP_N) {
            throw new IllegalArgumentException("Invalid topN");
        }
        this.raw = raw;
        this.start = start;
        this.end = end;
        this.topN = topN;
    }

    public void enableBuckets(RedisWindow buckets, MongoDatabase db) {
        this.buckets = buckets;
        this.bucketDb = db;
        this.bucketMode = true;
        cacheStatus = "bucket_pending";
    }

    public String cacheStatus() {
        return cacheStatus;
    }

    public Document sources() {
        return new Document(sources);
    }

    private RedisWindow.Result bucketWindow() {
        if (!bucketMode) return null;
        if (!bucketAttempted) {
            bucketAttempted = true;
            try {
                if (buckets != null) bucketResult = buckets.read(bucketDb, raw, start, end, topN);
            } catch (RuntimeException e) {
                cacheStatus = "bucket_error";
                java.util.logging.Logger.getLogger(Reader.class.getName())
                        .log(java.util.logging.Level.WARNING, "Redis bucket read failed; using MongoDB fallback", e);
            }
            if (bucketResult != null) cacheStatus = "bucket_hit";
            else if (!"bucket_error".equals(cacheStatus)) cacheStatus = "bucket_unavailable";
        }
        return bucketResult;
    }

    private void bucketSource(String field, RedisWindow.Result r) {
        sources.append(field, new Document("source", "redis_buckets").append("generation", r.token));
    }

    private void rawSource(String field) {
        String reason = bucketMode ? (bucketResult == null ? cacheStatus : "bucket_field_unavailable") : "raw_mode";
        sources.append(field, new Document("source", "raw").append("reason", reason));
    }

    public long activeSkiers() {
        RedisWindow.Result r = bucketWindow();
        if (r != null) { bucketSource("activeSkiers", r); return r.active; }
        rawSource("activeSkiers");
        return raw.activeSkiers(start, end);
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
        rawSource(field);
        return raw.swipeRate(start, end, unit);
    }

    public List<Document> mostActiveSkiers() {
        RedisWindow.Result r = bucketWindow();
        if (r != null) { bucketSource("mostActiveSkiers", r); return r.rankings; }
        rawSource("mostActiveSkiers");
        return raw.mostActiveSkiers(start, end, topN);
    }

    public List<Document> mostActiveResorts() {
        RedisWindow.Result r = bucketWindow();
        if (r != null && r.analytics != null) {
            bucketSource("mostActiveResorts", r);
            return r.analytics.resorts;
        }
        rawSource("mostActiveResorts");
        return raw.mostActiveResorts(start, end, topN);
    }

    public List<Document> participationPatterns() {
        RedisWindow.Result r = bucketWindow();
        if (r != null && r.analytics != null && r.analytics.participation != null) {
            bucketSource("participationPatterns", r);
            return r.analytics.participation;
        }
        rawSource("participationPatterns");
        return raw.participationPatterns(start, end);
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
