package util;

import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import redis.clients.jedis.*;
import java.util.logging.Logger;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

public final class Redis implements AutoCloseable {

    private static final Logger logger = Logger.getLogger(Redis.class.getName());
    private static final JsonWriterSettings JSON_SETTINGS = JsonWriterSettings.builder()
            .outputMode(JsonMode.EXTENDED).build();
    private final JedisPool pool;
    private static final int MAX_VALUE_BYTES = 1024 * 1024;
    private final long cooldownNanos;
    private final Object[] stripes = new Object[64];
    private long epoch, failedAt;
    private boolean openCircuit, probing;

    private Redis(JedisPool pool, long cooldownMs) {
        this.pool = pool;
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
            long cooldownMs = Long.parseLong(
                    System.getenv().getOrDefault(
                            "REDIS_FAILURE_COOLDOWN_MS", "5000"));

            if (cooldownMs < 1 || cooldownMs > 60000) {
                throw new IllegalArgumentException(
                        "Invalid REDIS_FAILURE_COOLDOWN_MS");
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
                    cooldownMs);

        } catch (RuntimeException e) {
            logger.warning("Redis initialization failed; using MongoDB");
            return null;
        }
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