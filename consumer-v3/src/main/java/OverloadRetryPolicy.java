import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.concurrent.ThreadLocalRandom;

final class OverloadRetryPolicy {
    static final int MAX_RETRIES = 20;
    static final long BUDGET_MS = 120_000;
    static boolean retryable(int code) {
        return code == 408 || code == 429 || code == 500 || code == 502 || code == 503 || code == 504;
    }
    static long retryAfterMillis(String value, long nowMs) {
        if (value == null) return 0;
        String text = value.trim();
        if (text.matches("[0-9]+")) {
            try { return Math.multiplyExact(Long.parseLong(text), 1000L); }
            catch (NumberFormatException | ArithmeticException e) { return Long.MAX_VALUE; }
        }
        try {
            long target = ZonedDateTime.parse(text, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant().toEpochMilli();
            return Math.max(0, target - nowMs);
        } catch (DateTimeParseException | ArithmeticException e) { return 0; }
    }
    static long delayMillis(int attempt, long retryAfter) {
        long backoff = Math.min(5000L, 100L << Math.min(6, Math.max(0, attempt)));
        long base = Math.max(backoff, retryAfter);
        long jitter = ThreadLocalRandom.current().nextLong(1, 501);
        return base > Long.MAX_VALUE - jitter ? Long.MAX_VALUE : base + jitter;
    }
}
