import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Which RabbitMQ broker owns which resort queue.
 *
 * Brokers come from -Drabbitmq.hosts=hostA,hostB,hostC (comma separated) or, when that property is
 * not set, the RABBITMQ_HOSTS environment variable (same format). Without either, the single
 * -Drabbitmq.host (default localhost) is used, which behaves exactly like the old one-broker setup.
 * Resort i lives on broker (i - 1) % N, so with three brokers: A = 1,4,7,10  B = 2,5,8  C = 3,6,9.
 * Ingest and consumer must use the same list in the same order.
 */
public final class RabbitBrokers {
    public static final int RESORT_COUNT = 10;
    private static final List<String> HOSTS = parse(
            System.getProperty("rabbitmq.hosts", System.getenv("RABBITMQ_HOSTS")),
            System.getProperty("rabbitmq.host", "localhost"));

    private RabbitBrokers() {
    }

    static List<String> parse(String hosts, String singleHost) {
        List<String> parsed = new ArrayList<>();
        if (hosts != null) {
            for (String host : hosts.split(",")) {
                if (!host.trim().isEmpty()) parsed.add(host.trim());
            }
        }
        if (parsed.isEmpty()) parsed.add(singleHost);
        return Collections.unmodifiableList(parsed);
    }

    public static List<String> hosts() {
        return HOSTS;
    }

    /** The broker that also carries the leaderboard fanout exchange. */
    public static String primaryHost() {
        return HOSTS.get(0);
    }

    public static int brokerFor(int resortId, int brokerCount) {
        return Math.floorMod(resortId - 1, brokerCount);
    }

    public static int brokerFor(int resortId) {
        return brokerFor(resortId, HOSTS.size());
    }

    /** Resorts whose queues live on the given broker. */
    public static List<Integer> resortsOf(int broker, int brokerCount) {
        List<Integer> resorts = new ArrayList<>();
        for (int resort = 1; resort <= RESORT_COUNT; resort++) {
            if (brokerFor(resort, brokerCount) == broker) resorts.add(resort);
        }
        return resorts;
    }
}
