import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import util.MongoDB;
import util.Redis;
import javax.servlet.http.*;
import java.io.IOException;
import java.nio.file.Path;
import java.time.*;
import java.util.concurrent.TimeUnit;

public final class DashboardServlet extends HttpServlet {
    private DashboardSnapshots snapshots;
    private RedisWindow buckets;

    @Override public void init() {
        if (!Boolean.parseBoolean(System.getenv().getOrDefault("SNAPSHOT_ENABLED", "false"))) return;
        long interval = DashboardSnapshots.seconds("SNAPSHOT_REFRESH_SECONDS", 10);
        long maxAge = DashboardSnapshots.seconds("SNAPSHOT_MAX_AGE_SECONDS", 30);
        long redisTtl = DashboardSnapshots.seconds("FALLBACK_REDIS_TTL_SECONDS", 30);
        if (Boolean.parseBoolean(System.getenv("REDIS_BUCKETS_ENABLED"))) {
            try { buckets = new RedisWindow(); }
            catch (RuntimeException e) { log("Dashboard Redis buckets unavailable", e); }
        }
        snapshots = new DashboardSnapshots(this::loadLive,
                () -> MongoDB.database(getServletContext()).getCollection("projection_state"), Redis.open(),
                Path.of("/var/lib/skitrak-snapshots/dashboard.json"),
                System.getenv().getOrDefault("SNAPSHOT_NODE_ID", "default"), Clock.systemUTC(), maxAge, redisTtl);
        snapshots.start(interval);
    }

    private Document loadLive(Instant start, Instant end) {
        MongoDatabase db = MongoDB.database(getServletContext());
        Reader reader = new MaterializedAnalytics(db).reader(start, end, DashboardSnapshots.TOP_N, false, false);
        if (buckets != null) reader.enableBuckets(buckets, db);
        return new Document("activeSkiers", reader.activeSkiers()).append("swipesPerSecond", reader.swipeRate("second"))
                .append("swipesPerMinute", reader.swipeRate("minute")).append("mostActiveSkiers", reader.mostActiveSkiers())
                .append("mostActiveResorts", reader.mostActiveResorts()).append("participationPatterns", reader.participationPatterns());
    }

    @Override protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
        res.setContentType("application/json");
        res.setCharacterEncoding("UTF-8");
        res.setHeader("Cache-Control", "no-store");
        if (!req.getParameterMap().isEmpty()) {
            res.sendError(400, "Dashboard uses a fixed rolling window");
            return;
        }
        boolean online = false;
        if (snapshots != null) {
            try {
                MongoDB.database(getServletContext()).withTimeout(2, TimeUnit.SECONDS).runCommand(new Document("ping", 1));
                online = true;
            } catch (RuntimeException ignored) { /* use fallback */ }
        }
        DashboardSnapshots.Result result = snapshots == null
                ? new DashboardSnapshots.Result("unavailable", null) : snapshots.read(online);
        res.setHeader("X-Data-Source", result.source);
        res.setHeader("X-Data-Stale", Boolean.toString(!"materialized".equals(result.source)));
        if (result.snapshot == null) {
            res.setStatus(503);
            res.getWriter().write("{\"message\":\"Dashboard data temporarily unavailable\"}");
        } else {
            res.setHeader("X-Data-As-Of", result.snapshot.getString("endTime"));
            res.getWriter().write(result.snapshot.toJson());
        }
    }

    @Override public void destroy() {
        if (snapshots != null) snapshots.close();
        if (buckets != null) buckets.close();
    }
}
