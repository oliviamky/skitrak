import util.SwipeBson;
import org.bson.Document;
import redis.clients.jedis.*;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;
import java.util.*;
import java.util.logging.Logger;

/** Rebuildable projection of journal-confirmed raw documents; not a source of truth. */
final class RedisBuckets implements AutoCloseable {
    static final String PREFIX = "skitrak:buckets:v1:";
    private static final Logger LOG = Logger.getLogger(RedisBuckets.class.getName());
    // Negative scores make ZRANGE sort vertical descending, skier ID ascending (Mongo/TopN tie rule).
    // Redis scripts do NOT roll back on errors. Any failed/uncertain pipeline poisons this generation.
    private static final int SCRIPT_BATCH_SIZE = 128;

    private static final String UPDATE = String.join("\n",
            "local ns = KEYS[1]",
            "local rates, resorts, counts, bitmaps, verticals = {}, {}, {}, {}, {}",

            "local function add(t, key, field, n)",
            "  local m = t[key]",
            "  if not m then m = {}; t[key] = m end",
            "  m[field] = (m[field] or 0) + n",
            "end",

            "local function bit(t, key, offset)",
            "  local m = t[key]",
            "  if not m then m = {}; t[key] = m end",
            "  m[offset] = true",
            "end",

            "local added = 0",

            "for i = 1, #ARGV, 8 do",
            "  local id, skier, sec, minute, five, v, resort, group = unpack(ARGV, i, i+7)",
            "  local vertical = tonumber(v)",

            "  if redis.call('SADD', ns .. 'seen', id) == 1 then",
            "    added = added + 1",

            "    add(verticals, ns .. 'm:' .. minute, skier, -vertical)",
            "    add(verticals, ns .. 'f:' .. five, skier, -vertical)",
            "    add(verticals, ns .. 'all', skier, -vertical)",

            "    add(rates, ns .. 'swipes:second', sec, 1)",

            "    add(resorts, ns .. 'resorts:all', resort, 1)",
            "    add(resorts, ns .. 'resorts:m:' .. minute, resort, 1)",

            "    local offset = tonumber(skier)",

            "    if offset and offset >= 1 and offset <= 100000 and offset == math.floor(offset) and string.format(\"%.0f\", offset) == skier then",

            "      add(counts, ns .. 'participation:all:counts', group, 1)",
            "      add(counts, ns .. 'participation:m:' .. minute .. ':counts', group, 1)",

            "      bit(bitmaps, ns .. 'participation:all:b:' .. group, skier)",
            "      bit(bitmaps, ns .. 'participation:m:' .. minute .. ':b:' .. group, skier)",

            "    else",
            "      redis.call('SET', ns .. 'participation:unsupported', '1')",
            "    end",

            "  end",
            "end",

            "local function flushHashes(t)",
            "  for key, fields in pairs(t) do",
            "    for field, n in pairs(fields) do redis.call('HINCRBY', key, field, n) end",
            "  end",
            "end",

            "flushHashes(rates); flushHashes(resorts); flushHashes(counts)",

            "for key, fields in pairs(verticals) do",
            "  for skier, delta in pairs(fields) do redis.call('ZINCRBY', key, delta, skier) end",
            "end",

            "for key, offsets in pairs(bitmaps) do",
            "  for offset in pairs(offsets) do redis.call('SETBIT', key, offset, 1) end",
            "end",

            "return added");
    private final JedisPool pool;
    final String namespace = PREFIX + UUID.randomUUID() + ":";
    final String runId;
    final long evictedKeys;
    private volatile boolean valid = true;
    private volatile long earliest = Long.MAX_VALUE, latest = Long.MIN_VALUE;
    long earliest() { return earliest; }
    long latest() { return latest; }

    RedisBuckets() {
        DefaultJedisClientConfig.Builder config = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis(2000).socketTimeoutMillis(10000);
        String password = System.getenv("REDIS_PASSWORD");
        if (password != null && !password.isEmpty()) config.password(password);
        pool = new JedisPool(new HostAndPort(System.getenv().getOrDefault("REDIS_HOST", "127.0.0.1"),
                Integer.parseInt(System.getenv().getOrDefault("REDIS_PORT", "6379"))), config.build());
        try (Jedis j = pool.getResource()) {
            if (!"noeviction".equals(j.configGet("maxmemory-policy").get("maxmemory-policy")))
                throw new IllegalStateException("Redis bucket projection requires noeviction");
            runId = runId(j);
            evictedKeys = evictedKeys(j);
            // Startup owns this namespace exclusively; Mongo readiness has already been invalidated.
            // Only remove this application's old projection keys, never FLUSHDB.
            String cursor = "0";
            do {
                ScanResult<String> scan = j.scan(cursor, new ScanParams().match(PREFIX + "*").count(1000));
                cursor = scan.getCursor();
                if (!scan.getResult().isEmpty()) j.unlink(scan.getResult().toArray(new String[0]));
            } while (!"0".equals(cursor));
            j.set(namespace + "alive", runId);
            j.set(namespace + "analyticsVersion", "2");
        } catch (RuntimeException e) { pool.close(); throw e; }
    }

    static String runId(Jedis j) {
        for (String line : j.info("server").split("\\r?\\n"))
            if (line.startsWith("run_id:")) return line.substring(7).trim();
        throw new IllegalStateException("Redis run_id missing");
    }

    static long evictedKeys(Jedis j) {
        for (String line : j.info("stats").split("\\r?\\n"))
            if (line.startsWith("evicted_keys:")) return Long.parseLong(line.substring(13).trim());
        throw new IllegalStateException("Redis eviction counter missing");
    }

    static RedisBuckets openOptional() {
        try {
            return new RedisBuckets();
        } catch (RuntimeException e) {
            LOG.log(java.util.logging.Level.WARNING, "REDIS_STARTUP_UNAVAILABLE: continuing with MongoDB", e);
            return null;
        }
    }

    boolean isValid() { return valid; }
    void invalidate() { valid = false; }

    boolean healthy() {
        if (!valid) return false;
        try (Jedis j = pool.getResource()) {
            boolean ok = runId.equals(runId(j)) && evictedKeys == evictedKeys(j) && runId.equals(j.get(namespace + "alive"))
                    && "noeviction".equals(j.configGet("maxmemory-policy").get("maxmemory-policy"));
            if (!ok) invalidate();
            return ok;
        } catch (RuntimeException e) { valid = false; return false; }
    }

    // Called only by the startup scan, before any delivery can be admitted.
    long sampleRebuild(long mongoDocuments, boolean finished) {
        try (Jedis j = pool.getResource()) {
            long seen = j.scard(namespace + "seen");
            String memory = j.info("memory").lines().filter(line -> line.startsWith("used_memory:"))
                    .map(line -> line.substring("used_memory:".length())).findFirst().orElse("unknown");
            if (finished && seen != mongoDocuments) invalidate();
            LOG.info("REDIS_REBUILD_" + (finished ? "VERIFICATION" : "PROGRESS")
                    + " namespace=" + namespace + " mongoDocuments=" + mongoDocuments
                    + " seen=" + seen + " expectedMinusSeen=" + (mongoDocuments - seen)
                    + " usedMemoryBytes=" + memory + " valid=" + valid);
            return seen;
        } catch (RuntimeException e) {
            invalidate();
            LOG.log(java.util.logging.Level.WARNING, "REDIS_REBUILD_SAMPLE_FAILED mongoDocuments=" + mongoDocuments, e);
            return -1;
        }
    }

    void addBatch(List<Document> docs) {
        if (!valid || docs.isEmpty()) return;

        try (Jedis j = pool.getResource()) {
            if (!runId.equals(j.get(namespace + "alive"))) {
                throw new IllegalStateException("Redis generation lost");
            }

            long min = Long.MAX_VALUE;
            long max = Long.MIN_VALUE;
            try (Pipeline p = j.pipelined()) {
                List<Response<Object>> results = new ArrayList<>();
                List<Integer> sizes = new ArrayList<>();
                for (int from = 0; from < docs.size(); from += SCRIPT_BATCH_SIZE) {
                    int to = Math.min(docs.size(), from + SCRIPT_BATCH_SIZE);
                    List<String> args = new ArrayList<>((to - from) * 8);
                    for (int i = from; i < to; i++) {
                        Document d = docs.get(i);
                        long ts = d.getDate("timestamp").getTime();
                        min = Math.min(min, ts);
                        max = Math.max(max, ts);
                        long vertical = ((Number) d.get("vertical")).longValue();
                        int time = ((Number) d.get("time")).intValue();
                        String resort = SwipeBson.stringId(d, "resortID");
                        String day = SwipeBson.stringId(d, "dayID");
                        String id = SwipeBson.uuid(d).toString();
                        String skier = SwipeBson.stringId(d, "skierID");
                        if (vertical <= 0 || time < 1 || time > 360 || id == null || skier == null
                                || resort == null || resort.indexOf(':') >= 0 || day == null) {
                            throw new IllegalArgumentException("Invalid persisted swipe for projection");
                        }

                        Collections.addAll(args, id, skier, Long.toString(Math.floorDiv(ts, 1000L)),
                                Long.toString(Math.floorDiv(ts, 60_000L)), Long.toString(Math.floorDiv(ts, 300_000L)),
                                Long.toString(vertical), resort, resort + ":" + day + ":" + ((time - 1) / 60));
                    }

                    results.add(p.eval(UPDATE, Collections.singletonList(namespace), args));
                    sizes.add(to - from);
                }

                p.sync();
                for (int i = 0; i < results.size(); i++) {
                    Object result = results.get(i).get();
                    if (!(result instanceof Long) || (Long) result < 0 || (Long) result > sizes.get(i)) {
                        throw new IllegalStateException("Unexpected Redis batch result");
                    }
                }
                earliest = Math.min(earliest, min);
                latest = Math.max(latest, max);
            }
        } catch (RuntimeException e) {
            valid = false;
            LOG.log(java.util.logging.Level.WARNING, "REDIS_BUCKETS_INVALID; rebuild on consumer restart", e);
        }
    }
    @Override public void close() { pool.close(); }
}
