import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.ReadPreference;
import org.bson.Document;
import redis.clients.jedis.*;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.resps.Tuple;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;

/** Exact [start,end) window at a clean committed checkpoint; otherwise caller uses Mongo raw. */
final class RedisWindow implements AutoCloseable {
    private static final long MINUTE = 60_000L, FIVE = 300_000L;
    private final JedisPool pool;
    RedisWindow() {
        DefaultJedisClientConfig.Builder config = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis(1000).socketTimeoutMillis(10000);
        String password = System.getenv("REDIS_PASSWORD");
        if (password != null && !password.isEmpty()) config.password(password);
        JedisPoolConfig pc = new JedisPoolConfig();
        pc.setMaxTotal(4);
        pc.setMaxIdle(4);
        pc.setMaxWait(java.time.Duration.ofMillis(500));
        pool = new JedisPool(pc, new HostAndPort(System.getenv().getOrDefault("REDIS_HOST", "127.0.0.1"),
                Integer.parseInt(System.getenv().getOrDefault("REDIS_PORT", "6379"))), config.build());
    }

    boolean ping() {
        try (Jedis jedis = pool.getResource()) {
            return "PONG".equals(jedis.ping());
        } catch (JedisException e) {
            return false;
        }
    }

    static final class Plan {
        final List<String> buckets = new ArrayList<>();
        final List<long[]> edges = new ArrayList<>();
    }
    // Greedy non-overlapping 5m and 1m buckets, raw only for sub-minute edges.
    static Plan plan(String ns, long start, long end) {
        Plan p = new Plan();
        long t = start;
        if (Math.floorMod(t, MINUTE) != 0) {
            long next = Math.min(end, t + MINUTE - Math.floorMod(t, MINUTE));
            p.edges.add(new long[]{t, next}); t = next;
        }
        while (end - t >= MINUTE) {
            long size = Math.floorMod(t, FIVE) == 0 && end - t >= FIVE ? FIVE : MINUTE;
            p.buckets.add(ns + (size == FIVE ? "f:" : "m:") + Math.floorDiv(t, size));
            t += size;
        }
        if (t < end) p.edges.add(new long[]{t, end});
        return p;
    }

    static final class Result {
        final long active;
        final List<Document> rankings;
        final String token;
        final Analytics analytics;

        Result(long active,
               List<Document> rankings,
               String token,
               Analytics analytics) {
            this.active = active;
            this.rankings = rankings;
            this.token = token;
            this.analytics = analytics;
        }
    }

    static final class Analytics {
        final List<Document> seconds;
        final List<Document> minutes;
        final List<Document> resorts;
        final List<Document> participation;

        Analytics(List<Document> seconds,
                  List<Document> minutes,
                  List<Document> resorts,
                  List<Document> participation) {
            this.seconds = seconds;
            this.minutes = minutes;
            this.resorts = resorts;
            this.participation = participation;
        }
    }

    private static boolean identity(Jedis j, Document meta) {
        String expected = meta.getString("runId");
        Object evictions = meta.get("evictedKeys");
        if (!(evictions instanceof Number)) return false;
        String evictionLine = "evicted_keys:" + ((Number) evictions).longValue();
        return Arrays.asList(j.info("stats").split("\\r?\\n")).contains(evictionLine)
                && expected != null && Arrays.asList(j.info("server").split("\\r?\\n")).contains("run_id:" + expected)
                && expected.equals(j.get(meta.getString("namespace") + "alive"))
                && "noeviction".equals(j.configGet("maxmemory-policy").get("maxmemory-policy"));
    }
    Result read(MongoDatabase db, SwipeQueries raw, Instant start, Instant end, int topN) {
        MongoCollection<Document> state = db.getCollection("projection_state").withReadPreference(ReadPreference.primary());
        Document filter = new Document("_id", "redis-buckets").append("ready", true);
        Document meta = state.find(filter).first();
        if (meta == null || meta.getString("token") == null || meta.getString("namespace") == null) return null;
        String ns = meta.getString("namespace");
        if (!ns.startsWith("skitrak:buckets:v1:")) return null;
        // Full-history query can directly read a single ZSET; common after a clean benchmark reset.
        // Never use it if any persisted timestamp falls outside the requested window.
        long startMs = start.toEpochMilli(), endMs = end.toEpochMilli();
        Object first = meta.get("earliestMs"), last = meta.get("latestMs");
        boolean coversAll = first instanceof Number && last instanceof Number
                && startMs <= ((Number) first).longValue() && endMs > ((Number) last).longValue();
        Plan plan = coversAll ? new Plan() : plan(ns, startMs, endMs);
        if (coversAll) plan.buckets.add(ns + "all");
        Map<String, Double> edges = new HashMap<>();
        // Exact raw boundary sums; full buckets are never scanned in Mongo.
        for (long[] e : plan.edges) {
            for (Document d : raw.verticalTotals(Instant.ofEpochMilli(e[0]), Instant.ofEpochMilli(e[1]))) {
                double v = ((Number) d.get("totalVertical")).doubleValue();
                edges.merge(d.getString("_id"), -v, Double::sum);
            }
        }
        String temp = "skitrak:buckets:query:" + UUID.randomUUID(), edgeKey = temp + ":edge";
        try (Jedis j = pool.getResource()) {
            if (!identity(j, meta)) return null;
            List<String> keys = new ArrayList<>(plan.buckets);
            if (!edges.isEmpty()) keys.add(edgeKey);
            long count = 0;
            List<Tuple> rows = Collections.emptyList();
            try {
                if (!keys.isEmpty()) {
                    try (Transaction tx = j.multi()) {
                        if (!edges.isEmpty()) { tx.zadd(edgeKey, edges); tx.expire(edgeKey, 60); }
                        String resultKey;
                        if (keys.size() == 1) resultKey = keys.get(0);
                        else {
                            tx.zunionstore(temp, keys.toArray(new String[0]));
                            tx.expire(temp, 60);
                            resultKey = temp;
                        }
                        Response<Long> countResult = tx.zcard(resultKey);
                        Response<List<Tuple>> rankResult = tx.zrangeWithScores(resultKey, 0, topN - 1);
                        List<Object> results = tx.exec();
                        if (results == null) throw new IllegalStateException("Redis union aborted");
                        for (Object result : results) if (result instanceof Throwable)
                            throw new IllegalStateException("Redis union failed", (Throwable) result);
                        count = countResult.get(); rows = rankResult.get();
                    }
                }
                Analytics analytics = "2".equals(j.get(ns + "analyticsVersion"))
                        ? readAnalytics(j, ns, raw, startMs, endMs, coversAll, topN) : null;
                // Reject if consumer admitted another write or restarted during our cross-store read.
                Document after = state.find(new Document(filter).append("token", meta.getString("token"))).first();
                if (after == null || !identity(j, meta)) return null;
                List<Document> rankings = new ArrayList<>(rows.size());
                for (Tuple tuple : rows) {
                    double v = -tuple.getScore();
                    if (v < 0 || v >= 9007199254740992d || v != Math.rint(v))
                        throw new IllegalStateException("Redis score outside exact integer range");
                    rankings.add(new Document("skierID", tuple.getElement()).append("totalVertical", (long) v));
                }
                return new Result(count, rankings, meta.getString("token"), analytics);
            } finally {
                j.unlink(temp, edgeKey);
            }
        }
    }

    private static final String UNION_COUNT = String.join("\n",
            "local dest = KEYS[1]",
            "redis.call('SET', dest, '', 'EX', 60)",
            "if #KEYS > 1 then",
            "  redis.call('BITOP', 'OR', dest, unpack(KEYS, 2))",
            "  redis.call('EXPIRE', dest, 60)",
            "end",
            "local count = redis.call('BITCOUNT', dest)",
            "for i = 1, #ARGV do",
            "  if redis.call('GETBIT', dest, ARGV[i]) == 0 then",
            "    count = count + 1",
            "  end",
            "end",
            "redis.call('DEL', dest)",
            "return count");

    private static final DateTimeFormatter ISO =
            DateTimeFormatter
                    .ofPattern(
                            "uuuu-MM-dd'T'HH:mm:ss.SSS'Z'",
                            Locale.ROOT
                    )
                    .withZone(ZoneOffset.UTC);

    static final class Parts {
        final List<Long> full = new ArrayList<>();
        final List<long[]> edges = new ArrayList<>();
    }

    static Parts split(long start, long end, long unit) {
        Parts p = new Parts();

        if (start >= end) return p;

        long t = start;
        long remainder = Math.floorMod(t, unit);

        if (remainder != 0) {
            long next = t + Math.min(
                    end - t,
                    unit - remainder
            );

            p.edges.add(new long[]{t, next});
            t = next;
        }

        while (end - t >= unit) {
            p.full.add(Math.floorDiv(t, unit));
            t += unit;
        }

        if (t < end) {
            p.edges.add(new long[]{t, end});
        }

        return p;
    }

    private static void mergeHash(
            Map<String, Long> out,
            Map<String, String> hash) {

        for (Map.Entry<String, String> e : hash.entrySet()) {
            out.merge(
                    e.getKey(),
                    Long.parseLong(e.getValue()),
                    Math::addExact
            );
        }
    }

    private static void mergeSeconds(
            Map<Long, Long> counts,
            List<Document> rows) {

        for (Document row : rows) {
            long sec = Instant.parse(
                    row.getString("bucket")
            ).getEpochSecond();

            counts.merge(
                    sec,
                    ((Number) row.get("swipes")).longValue(),
                    Math::addExact
            );
        }
    }

    private static List<Document> rateRows(
            Map<Long, Long> counts,
            long width) {

        List<Document> out = new ArrayList<>();

        for (Map.Entry<Long, Long> e :
                new TreeMap<>(counts).entrySet()) {

            if (e.getValue() != 0) {
                out.add(new Document(
                        "bucket",
                        ISO.format(
                                Instant.ofEpochSecond(
                                        Math.multiplyExact(
                                                e.getKey(), width
                                        )
                                )
                        )
                ).append("swipes", e.getValue()));
            }
        }

        return out;
    }

    private static List<Document> resortRows(
            Map<String, Long> counts,
            int topN) {

        List<Map.Entry<String, Long>> rows =
                new ArrayList<>(counts.entrySet());

        rows.sort(
                Comparator
                        .<Map.Entry<String, Long>, Long>comparing(
                                Map.Entry::getValue
                        )
                        .reversed()
                        .thenComparing(Map.Entry::getKey)
        );

        List<Document> out = new ArrayList<>();

        for (Map.Entry<String, Long> e :
                rows.subList(
                        0, Math.min(topN, rows.size())
                )) {

            out.add(new Document("resortID", e.getKey())
                    .append("totalSwipes", e.getValue()));
        }

        return out;
    }

    private static Document participationRow(
            String group,
            long count,
            long unique) {

        int first = group.indexOf(':');
        int last = group.lastIndexOf(':');

        if (first < 0 || last <= first) {
            throw new IllegalStateException(
                    "Invalid participation key"
            );
        }

        return new Document(
                "resortID", group.substring(0, first))
                .append(
                        "dayID",
                        group.substring(first + 1, last))
                .append(
                        "hour",
                        Integer.parseInt(
                                group.substring(last + 1)))
                .append("uniqueSkiers", unique)
                .append("totalSwipes", count);
    }

    private static Integer offset(String skier) {
        try {
            int n = Integer.parseInt(skier);

            return n >= 1
                    && n <= 100000
                    && Integer.toString(n).equals(skier)
                    ? n : null;

        } catch (NumberFormatException e) {
            return null;
        }
    }

    private Analytics readAnalytics(
            Jedis j,
            String ns,
            SwipeQueries raw,
            long start,
            long end,
            boolean coversAll,
            int topN) {

        Map<Long, Long> seconds = new TreeMap<>();
        Map<Long, Long> minutes = new TreeMap<>();

        Map<String, Long> resorts = new HashMap<>();
        Map<String, Long> counts = new HashMap<>();

        Map<String, List<String>> bitmapKeys = new HashMap<>();
        Map<String, Set<String>> edgeOffsets = new HashMap<>();

        boolean participationOK =
                j.get(ns + "participation:unsupported") == null;

        Parts minuteParts = coversAll
                ? new Parts()
                : split(start, end, MINUTE);

        // 1. Full-history query
        if (coversAll) {

            for (Map.Entry<String, String> e :
                    j.hgetAll(ns + "swipes:second").entrySet()) {

                seconds.put(
                        Long.parseLong(e.getKey()),
                        Long.parseLong(e.getValue())
                );
            }

            mergeHash(
                    resorts,
                    j.hgetAll(ns + "resorts:all")
            );

            if (participationOK) {
                mergeHash(
                        counts,
                        j.hgetAll(
                                ns + "participation:all:counts"
                        )
                );
            }

        } else {

            // 2. Partial-window query
            Parts secondParts = split(start, end, 1000L);

            for (int from = 0;
                 from < secondParts.full.size();
                 from += 512) {

                int to = Math.min(
                        secondParts.full.size(),
                        from + 512
                );

                String[] fields = new String[to - from];

                for (int i = from; i < to; i++) {
                    fields[i - from] =
                            Long.toString(secondParts.full.get(i));
                }

                List<String> values = j.hmget(
                        ns + "swipes:second",
                        fields
                );

                for (int i = 0; i < values.size(); i++) {
                    if (values.get(i) != null) {
                        seconds.put(
                                secondParts.full.get(from + i),
                                Long.parseLong(values.get(i))
                        );
                    }
                }
            }

            // 3. Partial-second boundaries
            for (long[] edge : secondParts.edges) {
                mergeSeconds(
                        seconds,
                        raw.swipeRate(
                                Instant.ofEpochMilli(edge[0]),
                                Instant.ofEpochMilli(edge[1]),
                                "second"
                        )
                );
            }

            // 4. Read complete minute buckets
            for (int from = 0;
                 from < minuteParts.full.size();
                 from += 64) {

                int to = Math.min(
                        minuteParts.full.size(),
                        from + 64
                );

                try (Pipeline p = j.pipelined()) {

                    List<Response<Map<String, String>>> rs =
                            new ArrayList<>();

                    List<Response<Map<String, String>>> ps =
                            new ArrayList<>();

                    for (int i = from; i < to; i++) {

                        long minute = minuteParts.full.get(i);

                        rs.add(p.hgetAll(
                                ns + "resorts:m:" + minute
                        ));

                        if (participationOK) {
                            ps.add(p.hgetAll(
                                    ns + "participation:m:"
                                            + minute + ":counts"
                            ));
                        }
                    }

                    p.sync();

                    for (int i = from; i < to; i++) {

                        mergeHash(
                                resorts,
                                rs.get(i - from).get()
                        );

                        if (participationOK) {

                            Map<String, String> bucket =
                                    ps.get(i - from).get();

                            mergeHash(counts, bucket);

                            for (String group : bucket.keySet()) {

                                bitmapKeys.computeIfAbsent(
                                        group,
                                        g -> new ArrayList<>()
                                ).add(
                                        ns + "participation:m:"
                                                + minuteParts.full.get(i)
                                                + ":b:" + group
                                );
                            }
                        }
                    }
                }
            }

            // 5. Partial-minute boundaries
            for (long[] edge : minuteParts.edges) {

                Instant a = Instant.ofEpochMilli(edge[0]);
                Instant b = Instant.ofEpochMilli(edge[1]);

                if (participationOK) {

                    for (Document row :
                            raw.participationEdgeRows(a, b)) {

                        String resort =
                                row.getString("resortID");

                        long n =
                                ((Number) row.get("swipes"))
                                        .longValue();

                        resorts.merge(
                                resort, n, Math::addExact
                        );

                        String group =
                                resort + ":"
                                        + row.getString("dayID")
                                        + ":"
                                        + ((Number) row.get("hour"))
                                                .intValue();

                        counts.merge(
                                group, n, Math::addExact
                        );

                        Integer id =
                                offset(row.getString("skierID"));

                        if (id == null) {
                            participationOK = false;
                        } else {
                            edgeOffsets.computeIfAbsent(
                                    group,
                                    g -> new HashSet<>()
                            ).add(id.toString());
                        }
                    }

                } else {

                    for (Document row :
                            raw.mostActiveResorts(a, b, 10)) {

                        resorts.merge(
                                row.getString("resortID"),
                                ((Number) row.get("totalSwipes"))
                                        .longValue(),
                                Math::addExact
                        );
                    }
                }
            }
        }

        // 6. Derive minute counts from second counts
        for (Map.Entry<Long, Long> e : seconds.entrySet()) {
            minutes.merge(
                    Math.floorDiv(e.getKey(), 60L),
                    e.getValue(),
                    Math::addExact
            );
        }

        // 7. Compute unique participation counts
        List<Document> participation =
                participationOK ? new ArrayList<>() : null;

        if (participationOK) {

            if (coversAll) {

                List<String> groups =
                        new ArrayList<>(counts.keySet());

                for (int from = 0;
                     from < groups.size();
                     from += 64) {

                    int to = Math.min(groups.size(), from + 64);

                    try (Pipeline p = j.pipelined()) {

                        List<Response<Long>> replies =
                                new ArrayList<>();

                        for (int i = from; i < to; i++) {
                            replies.add(
                                    p.bitcount(
                                            ns + "participation:all:b:"
                                                    + groups.get(i)
                                    )
                            );
                        }

                        p.sync();

                        for (int i = from; i < to; i++) {

                            String group = groups.get(i);

                            participation.add(
                                    participationRow(
                                            group,
                                            counts.get(group),
                                            replies.get(i - from).get()
                                    )
                            );
                        }
                    }
                }

            } else {

                for (String group : counts.keySet()) {

                    List<String> keys = new ArrayList<>();

                    String temp =
                            ns + "query:bitmap:"
                                    + UUID.randomUUID();

                    keys.add(temp);

                    keys.addAll(
                            bitmapKeys.getOrDefault(
                                    group,
                                    Collections.emptyList()
                            )
                    );

                    List<String> offsets =
                            new ArrayList<>(
                                    edgeOffsets.getOrDefault(
                                            group,
                                            Collections.emptySet()
                                    )
                            );

                    long unique;

                    try {

                        Object result = j.eval(
                                UNION_COUNT,
                                keys,
                                offsets
                        );

                        if (!(result instanceof Long)) {
                            throw new IllegalStateException(
                                    "Invalid bitmap union result"
                            );
                        }

                        unique = (Long) result;

                    } finally {
                        j.unlink(temp);
                    }

                    participation.add(
                            participationRow(
                                    group,
                                    counts.get(group),
                                    unique
                            )
                    );
                }
            }

            participation.sort(
                    Comparator.comparing(
                            (Document d) -> d.getString("resortID")
                    ).thenComparing(
                            d -> d.getString("dayID")
                    ).thenComparingInt(
                            d -> ((Number) d.get("hour")).intValue()
                    )
            );

            for (Document row : participation) {

                long unique =
                        ((Number) row.get("uniqueSkiers"))
                                .longValue();

                long swipes =
                        ((Number) row.get("totalSwipes"))
                                .longValue();

                if (unique <= 0 || unique > swipes) {
                    throw new IllegalStateException(
                            "Inconsistent participation bucket"
                    );
                }
            }
        }

        // 8. Return all four new analytics results
        return new Analytics(
                rateRows(seconds, 1),
                rateRows(minutes, 60),
                resortRows(resorts, topN),
                participation
        );
    }

    @Override public void close() { pool.close(); }
}
