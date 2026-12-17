import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.ReplaceOptions;
import org.bson.Document;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public final class MaterializedAnalytics {

    public static final String COLLECTION = "analytics_windows";
    public static final int MAX_TOP_N = 100;
    private static final int SCHEMA_VERSION = 1;
    private final SwipeQueries raw;
    private final MongoCollection<Document> snapshots;
    private final Clock clock;

    public MaterializedAnalytics(MongoDatabase db) {
        this(
                new SwipeQueries(db.getCollection("swipes")),
                db.getCollection(COLLECTION),
                Clock.systemUTC()
        );
    }

    public MaterializedAnalytics(SwipeQueries raw, MongoCollection<Document> snapshots, Clock clock) {
        this.raw = Objects.requireNonNull(raw);
        this.snapshots = snapshots.withReadPreference(ReadPreference.primary())
                .withWriteConcern(WriteConcern.ACKNOWLEDGED.withJournal(true));
        this.clock = Objects.requireNonNull(clock);
    }

    public static Document key(Instant start, Instant end) {
        if (!start.isBefore(end) || Duration.between(start, end).compareTo(Duration.ofHours(24)) > 0) {
            throw new IllegalArgumentException("Invalid analytics window (maximum 24 hours)");
        }

        Date from = Date.from(start);
        Date to = Date.from(end);

        if (!from.before(to)) {
            throw new IllegalArgumentException("Window is shorter than MongoDB timestamp precision");
        }

        return new Document("schemaVersion", SCHEMA_VERSION).append("startTime", from).append("endTime", to);
    }

    public Document refresh(Instant start, Instant end, Duration ttl) {
        Document id = key(start, end);
        Instant asOf = clock.instant();

        if (end.isAfter(asOf)) {
            throw new IllegalArgumentException("Cannot materialize a window ending in the future");
        }

        if (ttl.compareTo(Duration.ofSeconds(1)) < 0 || ttl.compareTo(Duration.ofDays(1)) > 0) {
            throw new IllegalArgumentException("TTL must be between 1 and 86400 seconds");
        }

        Document snapshot = new Document("_id", id).append("activeSkiers", raw.activeSkiers(start, end))
                .append("swipesPerSecond", raw.swipeRate(start, end, "second"))
                .append("swipesPerMinute", raw.swipeRate(start, end, "minute"))
                .append("mostActiveSkiers", raw.mostActiveSkiers(start, end, MAX_TOP_N))
                .append("mostActiveResorts", raw.mostActiveResorts(start, end, MAX_TOP_N))
                .append("participationPatterns", raw.participationPatterns(start, end));
        Instant publishedAt = clock.instant();
        Instant expiresAt = asOf.plus(ttl);

        if (!publishedAt.isBefore(expiresAt)) {
            throw new IllegalStateException("Snapshot expired while building");
        }

        String generation = UUID.randomUUID().toString();
        snapshot.append("generation", generation).append("computedFrom", Date.from(asOf))
                .append("publishedAt", Date.from(publishedAt)).append("expiresAt", Date.from(expiresAt));
        snapshots.replaceOne(new Document("_id", id), snapshot, new ReplaceOptions().upsert(true));

        return new Document("window", id).append("generation", generation).append("computedFrom", Date.from(asOf))
                .append("publishedAt", Date.from(publishedAt)).append("expiresAt", Date.from(expiresAt))
                .append("buildMs", Duration.between(asOf, publishedAt).toMillis())
                .append("refreshMs", Duration.between(asOf, clock.instant()).toMillis());
    }

    public static Document validFilter(Document id, Instant now) {
        Date date = Date.from(now);
        return new Document("_id", id).append("expiresAt", new Document("$gt", date))
                .append("computedFrom", new Document("$lte", date));
    }

    public Reader reader(Instant start, Instant end, int topN, boolean enabled, boolean singleSnapshot) {
        return new Reader(raw, snapshots, clock, start, end, topN, enabled, singleSnapshot);
    }

    public static List<Document> prefix(List<Document> rows, int topN) {
        return new ArrayList<>(rows.subList(0, Math.min(rows.size(), topN)));
    }
}