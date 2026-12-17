import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;

import java.time.Duration;
import java.time.Instant;

public final class AnalyticsRefresh {

    public static void main(String[] args) {
        if (args.length != 2 && args.length != 3) {
            throw new IllegalArgumentException("Usage: AnalyticsRefresh " + "startTime endTime [ttlSeconds=3600]");
        }

        Instant start = Instant.parse(args[0]);
        Instant end = Instant.parse(args[1]);
        Duration ttl = Duration.ofSeconds(args.length == 3 ? Long.parseLong(args[2]) : 3600);
        String uri = System.getenv("MONGODB_URI");

        if (uri == null || uri.isBlank()) {
            throw new IllegalStateException("Set MONGODB_URI first");
        }

        try (MongoClient client = MongoClients.create(uri)) {
            util.SwipeBson.requireCompactSchema(client.getDatabase("skitrak"));
            MaterializedAnalytics analytics = new MaterializedAnalytics(client.getDatabase("skitrak"));
            System.out.println("ANALYTICS_REFRESH_COMPLETED " + analytics.refresh(start, end, ttl).toJson());
        }
    }
}