package util;

import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import redis.clients.jedis.*;
import java.util.logging.Logger;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

public final class Redis implements AutoCloseable {

    private static final Logger logger = Logger.getLogger(Redis.class.getName());
    private static final JsonWriterSettings JSON_SETTINGS = JsonWriterSettings.builder()
            .outputMode(JsonMode.EXTENDED).build();
    private final JedisPool pool;
    private static final int MAX_VALUE_BYTES = 1024 * 1024;
    private final long ttlMillis;
    private final long metadataTtlNanos, cooldownNanos;
    private static final int METADATA_MAX_ENTRIES = 256;
    private final Map<String, Metadata> metadata = new LinkedHashMap<>(32, .75f, true);
    private final Object[] stripes = new Object[64];
    private long epoch, failedAt;
    private boolean openCircuit, probing;

    private static final class Metadata {
        final Document value;
        final long started;

        Metadata(Document value, long started) {
            this.value = value;
            this.started = started;
        }
    }

    private Redis(JedisPool pool, long ttlMillis, long metadataMs, long cooldownMs) {
        this.pool = pool;
        this.ttlMillis = ttlMillis;
        this.metadataTtlNanos = TimeUnit.MILLISECONDS.toNanos(metadataMs);
        this.cooldownNanos = TimeUnit.MILLISECONDS.toNanos(cooldownMs);

        for (int i = 0; i < stripes.length; i++) {
            stripes[i] = new Object();
        }
    }

    public static boolean enabled() {
        return Boolean.parseBoolean(System.getenv().getOrDefault("REDIS_ENABLED", "true"));
    }

    public static Redis open() {
        if (!enabled()) {
            return null;
        }
        try {
            String host = System.getenv().getOrDefault("REDIS_HOST", "127.0.0.1");
            if (host == null || host.isBlank()) {
                throw new IllegalArgumentException("Missing REDIS_HOST");
            }

            int port = Integer.parseInt(System.getenv().getOrDefault("REDIS_PORT", "6379"));
            long ttlMillis = Long.parseLong(
                    System.getenv().getOrDefault(
                            "REDIS_TTL_MS", "60000"));

            if (ttlMillis < 1 || ttlMillis > 60000) {
                throw new IllegalArgumentException(
                        "REDIS_TTL_MS must be 1..60000");
            }

            long metadataMs = Long.parseLong(
                    System.getenv().getOrDefault(
                            "METADATA_TTL_MS", "1000"));

            long cooldownMs = Long.parseLong(
                    System.getenv().getOrDefault(
                            "REDIS_FAILURE_COOLDOWN_MS", "5000"));

            if (metadataMs < 1 || metadataMs > 1000
                    || cooldownMs < 1 || cooldownMs > 60000) {

                throw new IllegalArgumentException(
                        "Invalid metadata TTL or cooldown");
            }
            JedisPoolConfig config = new JedisPoolConfig();
            config.setMaxTotal(16);
            config.setMaxIdle(8);
            config.setMinIdle(0);
            config.setMaxWait(Duration.ofMillis(100));

            DefaultJedisClientConfig.Builder client =
                    DefaultJedisClientConfig.builder()
                            .connectionTimeoutMillis(100)
                            .socketTimeoutMillis(100);

            String password = System.getenv("REDIS_PASSWORD");

            if (password != null && !password.isEmpty()) {
                client.password(password);
            }

            return new Redis(new JedisPool(
                    config,
                    new HostAndPort(host, port),
                    client.build()),
                    ttlMillis, metadataMs, cooldownMs);

        } catch (RuntimeException e) {
            logger.warning("Redis initialization failed; using MongoDB");
            return null;
        }
    }

    public long ttlMillis() {
        return ttlMillis;
    }

    public Document get(String key) {
        byte[] value = operation(() -> {
            try (Jedis jedis = pool.getResource()) {
                return jedis.get(
                        key.getBytes(StandardCharsets.UTF_8));
            }
        });

        if (value == null || value.length > MAX_VALUE_BYTES) {
            return null;
        }

        try {
            return Document.parse(
                    new String(value, StandardCharsets.UTF_8));

        } catch (RuntimeException malformedJson) {
            return null;
        }
    }

    public boolean put(String key, Document value, long ttlMs) {
        if (ttlMs <= 0) return false;

        byte[] encoded = value.toJson(JSON_SETTINGS)
                .getBytes(StandardCharsets.UTF_8);

        if (encoded.length > MAX_VALUE_BYTES) {
            return false;
        }

        return operation(() -> {
            try (Jedis jedis = pool.getResource()) {

                jedis.psetex(
                        key.getBytes(StandardCharsets.UTF_8),
                        ttlMs,
                        encoded);

                return true;
            }
        });
    }

    @Override
    public void close() {
        pool.close();
    }

    public Document metadata(
            String key,
            Supplier<Document> loader) {

        synchronized (stripes[
                (key.hashCode() & 0x7fffffff) % stripes.length]) {

            long now = System.nanoTime();

            synchronized (metadata) {
                Metadata cached = metadata.get(key);

                if (cached != null
                        && now - cached.started < metadataTtlNanos) {
                    return cached.value;
                }

                metadata.remove(key);
            }

            long started = System.nanoTime();

            Document found = loader.get();

            if (found != null
                    && System.nanoTime() - started < metadataTtlNanos) {

                synchronized (metadata) {

                    metadata.put(key, new Metadata(found, started));

                    while (metadata.size() > METADATA_MAX_ENTRIES) {
                        metadata.remove(
                                metadata.keySet().iterator().next());
                    }
                }
            }

            return found;
        }
    }

    public int metadataSize() {
        synchronized (metadata) {
            return metadata.size();
        }
    }

    public synchronized boolean coolingDown() {
        return openCircuit
                && (probing
                || System.nanoTime() - failedAt < cooldownNanos);
    }

    public static final class CircuitOpenException
            extends RuntimeException {

        private static final long serialVersionUID = 1L;

        CircuitOpenException() {
            super("Redis circuit open");
        }
    }

    private synchronized long acquire() {
        if (coolingDown()) {
            throw new CircuitOpenException();
        }

        if (openCircuit) {
            probing = true;
        }

        return epoch;
    }

    private synchronized void success(long ticket) {
        if (ticket == epoch && probing) {
            openCircuit = false;
            probing = false;
        }
    }

    private synchronized void failure(long ticket) {
        if (ticket != epoch) return;

        epoch++;

        failedAt = System.nanoTime();

        openCircuit = true;
        probing = false;
    }

    private synchronized boolean isProbe(long ticket) {
        return ticket == epoch && probing;
    }

    private <T> T operation(Supplier<T> action) {
        long ticket = acquire();

        try {
            if (isProbe(ticket)) {
                pool.clear();
            }

            T result = action.get();

            success(ticket);

            return result;

        } catch (RuntimeException e) {
            failure(ticket);
            throw e;
        }
    }
}