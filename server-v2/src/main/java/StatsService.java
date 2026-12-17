import org.bson.Document;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import java.util.function.Function;

public final class StatsService {

    private final BiPredicate<String, Set<String>> visible;
    private final Function<String, Document> read;
    private final long waitMs;

    public StatsService(SwipeQueries queries) {
        this(
                queries::containsEvents,
                queries::skierStats,
                1500
        );
    }

    public StatsService(BiPredicate<String, Set<String>> visible, Function<String, Document> read, long waitMs) {
        this.visible = visible;
        this.read = read;
        this.waitMs = waitMs;
    }

    public static final class NotReady extends Exception {
    }

    public static Set<String> tokens(String[] input) {
        if (input == null) {
            return Collections.emptySet();
        }

        if (input.length > 100) {
            throw new IllegalArgumentException("At most 100 pending event IDs per request");
        }
        Set<String> result = new LinkedHashSet<>();
        for (String token : input) {
            if (token == null || token.length() != 36 || !UUID.fromString(token).toString().equals(token)) {
                throw new IllegalArgumentException("Invalid eventId");
            }
            result.add(token);
        }
        return result;
    }

    public Document stats(String skierID, Set<String> ids) throws InterruptedException, NotReady {
        if (!ids.isEmpty()) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs);
            while (!visible.test(skierID, ids)) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new NotReady();
                }
                Thread.sleep(Math.min(25, Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining))));
            }
        }

        return read.apply(skierID).append("consistency", ids.isEmpty() ? "database" : "read-your-own-writes")
                .append("confirmedEventIds", new ArrayList<>(ids));
    }
}