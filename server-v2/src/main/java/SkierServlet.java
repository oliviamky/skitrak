import com.google.gson.Gson;
import com.google.gson.JsonSyntaxException;
import com.mongodb.MongoException;
import model.LiftRide;
import model.ResponseMsg;
import util.MongoDB;
import util.RequestStats;

import javax.servlet.AsyncContext;
import javax.servlet.AsyncEvent;
import javax.servlet.AsyncListener;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

public class SkierServlet extends HttpServlet {
    private static final int RESORT_ID_INDEX = 1;
    private static final int SEASON_ID_INDEX = 3;
    private static final int DAY_ID_INDEX = 5;
    private static final int SKIER_ID_INDEX = 7;
    private static final int HEALTH_PATH_LENGTH = 2;
    private static final int GET_URL_INDEX = 1;
    private static final int POST_PATH_LENGTH = 8;
    private static final int LIFT_RIDE_MAX_TIME = 360;
    private static final int LIFT_RIDE_ID_MAX = 40;
    private static final String GET_URL = "health";
    private static final String SEASON_PATH = "seasons";
    private static final String DAYS_PATH = "days";
    private static final String SKIERS_PATH = "skiers";
    private static final long ASYNC_TIMEOUT_MS = 5000;
    private static final String PUBLISH_FAILED = "{\"message\":\"Message publishing failed\"}";
    private static final Logger logger = Logger.getLogger(SkierServlet.class.getName());
    private static final AtomicLong publishedTotal = new AtomicLong();
    private final Gson gson = new Gson();
    private static final int[] liftVertical = {-1, 167, 74, 344, 273, 383, 397, 104, 88, 288, 183,
            204, 214, 222, 104, 364, 357, 213, 336, 173, 223, 267, 315, 250, 200, 368, 181, 223, 88, 138, 99,
            262, 213, 70, 125, 340, 63, 296, 103, 374, 269};
    private ShardedChannelPool channelPool;
    private QueuePressureMonitor queuePressureMonitor;
    private static final int POST_RATE_LIMIT = Integer.parseInt(System.getenv().getOrDefault("POST_RATE_LIMIT", "0"));
    private static long windowStartNs = System.nanoTime();
    private static int windowCount;

    private static String newEventId() {
        long now = System.currentTimeMillis();
        if (now < 0 || now > 0xFFFFFFFFFFFFL) {
            throw new IllegalStateException("UUIDv7 timestamp out of range");
        }

        UUID random = UUID.randomUUID();
        long msb = (now << 16)
                | 0x7000L
                | (random.getMostSignificantBits() & 0x0FFFL);
        return new UUID(msb, random.getLeastSignificantBits()).toString();
    }

    public static synchronized boolean allowPost() {
        long now = System.nanoTime();
        if (now - windowStartNs >= 1_000_000_000L) {
            windowStartNs = now;
            windowCount = 0;
        }
        if (windowCount >= POST_RATE_LIMIT) {
            return false;
        }
        windowCount++;
        return true;
    }

    @Override
    public void init() throws ServletException{
        try{
            channelPool = new ShardedChannelPool();
            queuePressureMonitor = QueuePressureMonitor.startFromEnv();
        } catch (Exception e) {
            if (channelPool != null) channelPool.close();
            throw new ServletException("Failed to initialize ingest server", e);
        }
    }

    @Override
    public void destroy() {
        if (queuePressureMonitor != null) {
            queuePressureMonitor.close();
        }
        ShardedChannelPool pool = channelPool;
        channelPool = null;

        if (pool != null) {
            pool.close();
        }

        super.destroy();
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse res)
            throws IOException {
        logger.info("GET request received: " + req.getServletPath());
        res.setContentType("application/json");
        res.setCharacterEncoding("UTF-8");
        String urlPath = req.getServletPath();
        RequestStats.incrementGet();
        if ("/skiers".equals(urlPath)) {
            handleStats(req, res);
            return;
        }
        if (urlPath == null || urlPath.isEmpty()) {
            res.setStatus(HttpServletResponse.SC_NOT_FOUND);
            res.getWriter().write(gson.toJson(new ResponseMsg("missing parameters")));
            return;
        }
        String[] urlParts = urlPath.split("/");
        if (!isGetUrlValid(urlParts)) {
            logger.warning("Invalid URL: " + req.getServletPath());
            res.setStatus(HttpServletResponse.SC_BAD_REQUEST);
            res.getWriter().write(gson.toJson(new ResponseMsg("invalid url")));
        } else {
            logger.info("Valid GET request processed for: " + req.getServletPath());
            if ("127.0.0.1".equals(req.getRemoteAddr()) || "::1".equals(req.getRemoteAddr())
                    || "0:0:0:0:0:0:0:1".equals(req.getRemoteAddr())) {
                res.setHeader("X-SkiTrak-Confirmed", Long.toString(publishedTotal.get()));
            }
            res.setStatus(HttpServletResponse.SC_OK);
            ResponseMsg response = new ResponseMsg("GET request processed for health");
            res.getWriter().write(gson.toJson(response));
        }
    }

    private void handleStats(HttpServletRequest req, HttpServletResponse res) throws IOException {
        String path = req.getPathInfo();
        if (path == null || !path.matches("/[0-9]+/stats")) {
            res.setStatus(HttpServletResponse.SC_NOT_FOUND);
            res.getWriter().write("{\"message\":\"expected /skiers/{skierID}/stats\"}");
            return;
        }

        try {
            int skier = Integer.parseInt(path.split("/")[1]);
            if (skier <= 0) {
                throw new IllegalArgumentException("Invalid skierID");
            }
            StatsService stats = new StatsService(new SwipeQueries(MongoDB.database(getServletContext())));
            res.setHeader("Cache-Control", "no-store");
            res.getWriter().write(
                    stats.stats(Integer.toString(skier), StatsService.tokens(
                            req.getParameterValues("afterEventId"))).toJson());
        } catch (IllegalArgumentException e) {
            res.setStatus(HttpServletResponse.SC_BAD_REQUEST);
            res.getWriter().write("{\"message\":\"invalid skierID or consistency token\"}");
        } catch (StatsService.NotReady e) {
            res.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
            res.setHeader("Retry-After", "1");
            res.getWriter().write("{\"message\":\"writes not yet visible; retry with the same tokens\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            res.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
            res.getWriter().write("{\"message\":\"read interrupted\"}");
        } catch (MongoException | IllegalStateException e) {
            res.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
            res.getWriter().write("{\"message\":\"database unavailable\"}");
        }
    }

    @Override
    protected void doPost(HttpServletRequest req, HttpServletResponse res) throws IOException {
        res.setContentType("application/json");
        res.setCharacterEncoding("UTF-8");
        if (POST_RATE_LIMIT > 0 && !allowPost()) {
            res.setStatus(429);
            res.setHeader("Retry-After", "1");
            res.getWriter().write("{\"message\":\"rate limit exceeded\"}");
            return;
        }
        String urlPath = req.getPathInfo();
        if (urlPath == null || urlPath.isEmpty()) {
            res.setStatus(HttpServletResponse.SC_NOT_FOUND);
            res.getWriter().write("{\"message\":\"missing parameters\"}");
            return;
        }
        // Expected URL:
        //skiers/{resortID}/seasons/{seasonID}/days/{dayID}/skiers/{skierID}
        // urlParts = ["", "1", "seasons", "2019", "days", "1", "skiers","123"]
        String[] urlParts = urlPath.split("/");
        if (!isUrlValid(urlParts)) {
            res.setStatus(HttpServletResponse.SC_BAD_REQUEST);
            res.getWriter().write("{\"message\":\"invalid url\"}");
            return;
        }

        try {
            LiftRide liftRide = parseLiftRide(req.getInputStream().readAllBytes(), req.getCharacterEncoding());
            if (liftRide == null || !isLiftRideValid(liftRide)) {
                res.setStatus(HttpServletResponse.SC_BAD_REQUEST);
                res.getWriter().write("{\"message\":\"invalid JSON body\"}");
                return;
            }
            String resortId = Integer.toString(Integer.parseInt(urlParts[1]));
            String dayId = Integer.toString(Integer.parseInt(urlParts[5]));
            String skierId = Integer.toString(Integer.parseInt(urlParts[7]));
            String timestamp = nowIso();
            String eventId = req.getHeader("Idempotency-Key");
            if (eventId == null) {
                eventId = newEventId();
            } else {
                try {
                    String normalized = UUID.fromString(eventId).toString();
                    if (!normalized.equalsIgnoreCase(eventId)) {
                        throw new IllegalArgumentException("Invalid UUID format");
                    }
                    eventId = normalized;
                } catch (IllegalArgumentException e) {
                    res.setStatus(HttpServletResponse.SC_BAD_REQUEST);
                    res.getWriter().write("{\"message\":\"Invalid Idempotency-Key\"}");
                    return;
                }
            }
            int liftId = liftRide.getLiftID(), time = liftRide.getTime(), vertical = liftVertical[liftId];
            String configuredId = System.getProperty("server.id", "1");
            if (queuePressureMonitor != null) {
                int status = queuePressureMonitor.admit(Integer.parseInt(resortId));
                if (status != 0) {
                    res.setStatus(status);
                    res.setHeader("Retry-After", status == 503 ? "5" : "1");
                    res.setHeader("Cache-Control", "no-store");
                    res.getWriter().write(status == 429 ? "{\"message\":\"ingest rate limited\"}"
                            : "{\"message\":\"ingest temporarily unavailable\"}");
                    return;
                }
            }
            String msg = queueMessage(eventId, resortId, dayId, skierId, "server" + configuredId,
                    timestamp, liftId, vertical, time);
            publishEvent(req, res, resortId, msg);
        } catch (JsonSyntaxException e) {
            res.setStatus(HttpServletResponse.SC_BAD_REQUEST);
            res.getWriter().write("{\"message\":\"invalid JSON format\"}");
        }
    }

    private void publishEvent(HttpServletRequest req, HttpServletResponse res, String resortId, String msg)
            throws IOException {
        AsyncContext context;
        try {
            context = req.startAsync();
        } catch (IllegalStateException e) {
            logger.log(Level.WARNING, "Cannot start asynchronous publish response", e);
            res.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
            res.setHeader("Retry-After", "1");
            res.getWriter().write(PUBLISH_FAILED);
            return;
        }

        PublishResponse response = new PublishResponse(context, res);
        try {
            context.addListener(response);
            // The container starts this timer after doPost returns. Publisher confirms time out after 3 s.
            context.setTimeout(ASYNC_TIMEOUT_MS);
            CompletableFuture<Void> confirmation = channelPool.publishAsync(resortId, msg);
            confirmation.whenComplete((ignored, failure) -> {
                if (failure == null) publishedTotal.incrementAndGet();
                response.schedule(msg, failure);
            });
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            response.finish(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "{\"message\":\"Publishing interrupted\"}");
        } catch (IOException | RuntimeException e) {
            logger.log(Level.WARNING, "RabbitMQ publish failed", e);
            response.finish(HttpServletResponse.SC_SERVICE_UNAVAILABLE, PUBLISH_FAILED);
        }
    }

    private static final class PublishResponse implements AsyncListener {
        private final AsyncContext context;
        private final HttpServletResponse response;
        private volatile boolean finished;

        PublishResponse(AsyncContext context, HttpServletResponse response) {
            this.context = context;
            this.response = response;
        }

        void schedule(String message, Throwable failure) {
            if (finished) return;
            try {
                context.start(() -> {
                    if (failure == null) {
                        finish(HttpServletResponse.SC_CREATED, message);
                    } else {
                        logger.log(Level.WARNING, "RabbitMQ confirmation failed", failure);
                        finish(HttpServletResponse.SC_SERVICE_UNAVAILABLE, PUBLISH_FAILED);
                    }
                });
            } catch (RuntimeException e) {
                // A live request still has its container timeout listener if scheduling is rejected.
                if (!finished) logger.log(Level.WARNING, "Cannot schedule publish response", e);
            }
        }

        // Serialize the write AND complete so a concurrent timeout listener cannot return
        // to Tomcat's default error handling while another thread is still writing.
        synchronized void finish(int status, String body) {
            if (finished) return;
            finished = true;
            try {
                response.setStatus(status);
                if (status == HttpServletResponse.SC_SERVICE_UNAVAILABLE) response.setHeader("Retry-After", "1");
                response.getWriter().write(body);
            } catch (IOException | RuntimeException e) {
                logger.log(Level.FINE, "Could not write publish response", e);
            } finally {
                try {
                    context.complete();
                } catch (IllegalStateException e) {
                    logger.log(Level.FINE, "Publish request already ended", e);
                }
            }
        }

        @Override public void onTimeout(AsyncEvent event) {
            finish(HttpServletResponse.SC_SERVICE_UNAVAILABLE, PUBLISH_FAILED);
        }

        @Override public void onError(AsyncEvent event) {
            finish(HttpServletResponse.SC_SERVICE_UNAVAILABLE, PUBLISH_FAILED);
        }

        @Override public synchronized void onComplete(AsyncEvent event) {
            finished = true;
        }

        @Override public void onStartAsync(AsyncEvent event) {
            // This servlet uses one async cycle per accepted request.
        }
    }

    private String queueMessage(String eventId, String resortId, String dayId, String skierId,
                               String serverId, String timestamp, int liftId, int vertical, int time){
        return new StringBuilder(256).append("{\"eventId\":\"").append(eventId)
                .append("\",\"resortID\":\"").append(resortId)
                .append("\",\"dayID\":\"").append(dayId)
                .append("\",\"skierID\":\"").append(skierId)
                .append("\",\"liftID\":\"").append(liftId)
                .append("\",\"vertical\":").append(vertical)
                .append(",\"time\":").append(time)
                .append(",\"timestamp\":\"").append(timestamp)
                .append("\",\"serverId\":\"").append(serverId).append("\"}").toString();
    }

    // ---- ingest hot-path helpers (package-private for testing) ----

    private static final Gson FALLBACK_GSON = new Gson();

    /** Fast path for the exact body {"time":N,"liftID":M} (either order, optional spaces, plain ints, no other keys);
     *  everything else goes through Gson, so validation behaviour is identical to the old code. */
    static LiftRide parseLiftRide(byte[] body, String charset) throws IOException {
        LiftRide fast = parseLiftRideFast(body);
        if (fast != null) return fast;
        java.nio.charset.Charset cs = charset == null ? java.nio.charset.StandardCharsets.ISO_8859_1
                : java.nio.charset.Charset.forName(charset);
        return FALLBACK_GSON.fromJson(new String(body, cs), LiftRide.class);
    }

    private static boolean isWs(byte c) { return c == ' ' || c == '\t' || c == '\n' || c == '\r'; }

    static LiftRide parseLiftRideFast(byte[] b) {
        int n = b.length, i = 0;
        int time = 0, lift = 0; boolean haveTime = false, haveLift = false;
        while (i < n && isWs(b[i])) i++;
        if (i >= n || b[i++] != '{') return null;
        for (int field = 0; field < 2; field++) {
            while (i < n && isWs(b[i])) i++;
            if (i >= n || b[i++] != '"') return null;
            boolean isTime;
            if (i + 5 <= n && b[i] == 't' && b[i + 1] == 'i' && b[i + 2] == 'm' && b[i + 3] == 'e' && b[i + 4] == '"') { isTime = true; i += 5; }
            else if (i + 7 <= n && b[i] == 'l' && b[i + 1] == 'i' && b[i + 2] == 'f' && b[i + 3] == 't'
                    && b[i + 4] == 'I' && b[i + 5] == 'D' && b[i + 6] == '"') { isTime = false; i += 7; }
            else return null;
            while (i < n && isWs(b[i])) i++;
            if (i >= n || b[i++] != ':') return null;
            while (i < n && isWs(b[i])) i++;
            int start = i; long v = 0;
            while (i < n && b[i] >= '0' && b[i] <= '9') { v = v * 10 + (b[i] - '0'); if (v > 1_000_000_000L) return null; i++; }
            int digits = i - start;
            if (digits == 0 || (digits > 1 && b[start] == '0')) return null;
            if (isTime) { if (haveTime) return null; haveTime = true; time = (int) v; }
            else { if (haveLift) return null; haveLift = true; lift = (int) v; }
            while (i < n && isWs(b[i])) i++;
            if (i >= n) return null;
            if (field == 0) { if (b[i++] != ',') return null; }
            else { if (b[i++] != '}') return null; }
        }
        while (i < n && isWs(b[i])) i++;
        if (i != n || !haveTime || !haveLift) return null;
        return new LiftRide(time, lift);
    }

    private static final class SecondPrefix {
        final long second; final String prefix;
        SecondPrefix(long second, String prefix) { this.second = second; this.prefix = prefix; }
    }
    private static volatile SecondPrefix cachedSecond = new SecondPrefix(Long.MIN_VALUE, "");

    /** ISO-8601 UTC with millisecond precision, e.g. 2026-12-19T12:00:00.123Z (Instant.parse accepts it). */
    static String nowIso() {
        long ms = System.currentTimeMillis();
        long sec = Math.floorDiv(ms, 1000L);
        SecondPrefix c = cachedSecond;
        if (c.second != sec) {
            String t = Instant.ofEpochSecond(sec).toString();   // yyyy-MM-ddTHH:mm:ssZ
            c = new SecondPrefix(sec, t.substring(0, t.length() - 1));
            cachedSecond = c;
        }
        int milli = (int) Math.floorMod(ms, 1000L);
        return new StringBuilder(24).append(c.prefix).append('.')
                .append((char) ('0' + milli / 100)).append((char) ('0' + milli / 10 % 10)).append((char) ('0' + milli % 10))
                .append('Z').toString();
    }

    private boolean isGetUrlValid(String[] urlParts){
        //expected:["","health"];
        if(urlParts.length != HEALTH_PATH_LENGTH){
            return false;
        }
        return urlParts[GET_URL_INDEX].equals(GET_URL);
    }

    private boolean isUrlValid(String[] urlParts) {
        // Expected URL:
        //skiers/{resortID}/seasons/{seasonID}/days/{dayID}/skiers/{skierID}
        // urlParts = ["", "1", "seasons", "2019", "days", "1", "skiers","123"]
        if (urlParts.length != POST_PATH_LENGTH) {
            return false;
        }
        try {
            // Check structure
            if (!urlParts[SEASON_ID_INDEX - 1].equals(SEASON_PATH) || !urlParts[DAY_ID_INDEX - 1].equals(DAYS_PATH) ||
                    !urlParts[SKIER_ID_INDEX - 1].equals(SKIERS_PATH)) {
                return false;
            }
            // Validate numeric parameters
            int resortId = Integer.parseInt(urlParts[RESORT_ID_INDEX]); // resortID
            int seasonId = Integer.parseInt(urlParts[SEASON_ID_INDEX]); // seasonID
            int dayId = Integer.parseInt(urlParts[DAY_ID_INDEX]); // dayID
            int skierId = Integer.parseInt(urlParts[SKIER_ID_INDEX]); // skierID
            if(resortId <= 0 || resortId > 10 || seasonId <= 0 || dayId <= 0 || skierId <= 0){
                logger.info("URL path must be positive integers");
                return false;
            }
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private boolean isLiftRideValid(LiftRide liftRide) {
        return liftRide.getTime() > 0 && liftRide.getTime() <= LIFT_RIDE_MAX_TIME && liftRide.getLiftID() > 0
                && liftRide.getLiftID() <= LIFT_RIDE_ID_MAX;
    }
}
