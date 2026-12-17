import com.mongodb.MongoException;
import org.bson.Document;
import util.MongoDB;

import javax.servlet.ServletException;
import javax.servlet.http.*;
import java.io.IOException;
import java.time.Instant;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.UUID;
import java.util.function.Supplier;
import util.Redis;

import com.mongodb.client.MongoDatabase;

public class MetricsServlet extends HttpServlet {
    private Redis redis;
    private RedisWindow buckets;
    private boolean redisConfigured;

    @Override
    public void init() {
        redisConfigured = Redis.enabled();
        redis = Redis.open();
        if (Boolean.parseBoolean(System.getenv().getOrDefault("REDIS_BUCKETS_ENABLED", "false"))) buckets = new RedisWindow();
    }

    @Override
    public void destroy() {
        if (redis != null) {
            redis.close();
        }
        if (buckets != null) buckets.close();
    }

    @Override
    protected void doHead(HttpServletRequest req, HttpServletResponse res) throws IOException, ServletException {
        if (!"redis".equals(req.getParameter("readiness"))) {
            super.doHead(req, res);
            return;
        }
        res.setHeader("Cache-Control", "no-store");
        res.setStatus(redisConfigured && buckets != null && buckets.ping()
                ? HttpServletResponse.SC_NO_CONTENT : HttpServletResponse.SC_SERVICE_UNAVAILABLE);
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
        res.setContentType("application/json");
        res.setCharacterEncoding("UTF-8");
        res.setHeader("Cache-Control", "no-store");
        String incomingId = req.getHeader("X-Request-ID");
        String requestId = incomingId != null && incomingId.matches("[A-Za-z0-9._-]{1,64}")
                ? incomingId : UUID.randomUUID().toString();
        res.setHeader("X-Request-ID", requestId);
        long requestStart = System.nanoTime();
        final String skier, resort, day;
        final int topN;
        final Instant start, end;
        final String analyticsMode;

        try {
            skier = positive(req, "skierID", 1);
            resort = positive(req, "resortID", 1);
            day = positive(req, "dayID", 1);
            topN = Integer.parseInt(positive(req, "topN", 100));
            start = Instant.parse(required(req, "startTime"));
            end = Instant.parse(required(req, "endTime"));
            analyticsMode = req.getParameter("analyticsMode") == null ? (buckets == null ? "raw" : "buckets") : req.getParameter("analyticsMode");

            if (!"raw".equals(analyticsMode) && !"preaggregated".equals(analyticsMode) && !"snapshot".equals(analyticsMode)
                    && !"redis".equals(analyticsMode) && !"buckets".equals(analyticsMode)) {
                throw new IllegalArgumentException("Invalid analyticsMode");
            }
            start.toEpochMilli();
            end.toEpochMilli();
            if (Integer.parseInt(resort) > 10 || topN > 100 || !start.isBefore(end) || Duration.between(start, end)
                    .compareTo(Duration.ofHours(24)) > 0) {
                throw new IllegalArgumentException("Invalid query scope");
            }
        } catch (IllegalArgumentException | DateTimeParseException | ArithmeticException e) {
            res.setStatus(400);
            res.getWriter().write("{\"message\":\"invalid IDs/topN, analyticsMode or UTC time range (maximum 24h)\"}");
            return;
        }

        try {
            MongoDatabase db = MongoDB.database(getServletContext());
            SwipeQueries q = new SwipeQueries(db);
            Reader reader = new MaterializedAnalytics(db).reader(start, end, topN, !"raw".equals(analyticsMode) && !"buckets".equals(analyticsMode),
                    "snapshot".equals(analyticsMode) || "redis".equals(analyticsMode));
            if ("redis".equals(analyticsMode)) {
                reader.enableRedis(redis, redisConfigured);
            }
            if ("buckets".equals(analyticsMode)) reader.enableBuckets(buckets, db);
            QueryLog queries = new QueryLog(requestId, analyticsMode, reader);
            Document core = new Document("skierStats",
                    queries.timed("skierStats", () -> q.skierStats(skier)))
                    .append("resortLeaderboard",
                            queries.timed("resortLeaderboard", () -> q.leaderboard(resort, day, topN)))
                    .append("resortsVisited", queries.timed("resortsVisited", () -> q.resortsVisited(skier)))
                    .append("activeSkiers", queries.timed("activeSkiers", reader::activeSkiers));

            Document analytics = new Document("swipesPerSecond", queries.timed("swipesPerSecond",
                            () -> reader.swipeRate("second")))
                    .append("swipesPerMinute", queries.timed("swipesPerMinute",
                            () -> reader.swipeRate("minute")))
                    .append("mostActiveSkiers", queries.timed("mostActiveSkiers",
                                    reader::mostActiveSkiers))
                    .append("mostActiveResorts", queries.timed("mostActiveResorts", reader::mostActiveResorts))
                    .append("participationPatterns",
                            queries.timed("participationPatterns", reader::participationPatterns));
            Document scope = new Document("skierID", skier).append("resortID", resort).append("dayID", day)
                    .append("topN", topN).append("startTime", start.toString()).append("endTime", end.toString());
            Document response = new Document("scope", scope)
                    .append("coreQueries", core)
                    .append("analyticsQueries", analytics)
                    .append("queryLatencyMs", queries.latency)
                    .append("analyticsMode", analyticsMode)
                    .append("cacheStatus", reader.cacheStatus())
                    .append("analyticsQuerySources", reader.sources());

            if (!"raw".equals(analyticsMode)) {
                response.append(
                        "cacheReadStats", reader.cacheReadStats());
            }

            res.getWriter().write(response.toJson());
        } catch (MongoException | IllegalStateException e) {
            log("METRICS_REQUEST_FAILED requestId=" + requestId + " mode=" + analyticsMode
                    + " elapsedMs=" + elapsedMs(requestStart), e);
            res.setStatus(503);
            res.getWriter().write("{\"message\":\"database unavailable or query timed out\"}");
        }
    }

    private static String required(HttpServletRequest req, String key) {
        String value = req.getParameter(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing " + key);
        }
        return value;
    }

    private static String positive(HttpServletRequest req, String key, int fallback) {
        String value = req.getParameter(key);
        int parsed = value == null ? fallback : Integer.parseInt(value);
        if (parsed <= 0) {
            throw new IllegalArgumentException("Invalid " + key);
        }
        return Integer.toString(parsed);
    }

    private static double elapsedMs(long start) {
        return (System.nanoTime() - start) / 1_000_000.0;
    }

    private final class QueryLog {
        final Document latency = new Document();
        final String requestId, mode;
        final Reader reader;

        QueryLog(String requestId, String mode, Reader reader) {
            this.requestId = requestId;
            this.mode = mode;
            this.reader = reader;
        }

        <T> T timed(String name, Supplier<T> query) {
            long start = System.nanoTime();
            boolean success = false;
            try {
                T result = query.get();
                success = true;
                return result;
            } catch (RuntimeException e) {
                throw new IllegalStateException("Metrics query failed: " + name, e);
            } finally {
                double elapsed = elapsedMs(start);
                latency.append(name, elapsed);
                Document source = reader.sources().get(name, Document.class);
                String fallback = "none";
                if (source != null && !"raw".equals(mode)) {
                    if ("raw".equals(source.getString("source"))) fallback = source.getString("reason");
                    else if ("redis".equals(mode) && "materialized".equals(source.getString("source")))
                        fallback = reader.cacheStatus();
                }
                if (!success || !"none".equals(fallback)) {
                    log((success ? "METRICS_QUERY_FALLBACK" : "METRICS_QUERY_FAILED") + " requestId=" + requestId
                            + " query=" + name + " elapsedMs=" + elapsed + " mode=" + mode
                            + " fallbackReason=" + fallback + " cacheStatus=" + reader.cacheStatus());
                }
            }
        }
    }
}
