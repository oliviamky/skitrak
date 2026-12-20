import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes to the broker that owns the resort's queue. One {@link ChannelPool} per broker, each
 * with its own connection, channels and in-flight window, so a slow broker only throttles its own
 * resorts. With a single host this is the same as using one ChannelPool.
 */
public class ShardedChannelPool implements AutoCloseable {
    private final List<ChannelPool> pools = new ArrayList<>();

    public ShardedChannelPool() throws Exception {
        this(RabbitBrokers.hosts());
    }

    public ShardedChannelPool(List<String> hosts) throws Exception {
        try {
            for (int broker = 0; broker < hosts.size(); broker++) {
                pools.add(new ChannelPool(hosts.get(broker), RabbitBrokers.resortsOf(broker, hosts.size())));
            }
        } catch (Exception e) {
            close();
            throw e;
        }
    }

    public CompletableFuture<Void> publishAsync(String resortId, String message)
            throws IOException, InterruptedException {
        return pools.get(brokerOf(resortId)).publishAsync(resortId, message);
    }

    private int brokerOf(String resortId) throws IOException {
        try {
            return RabbitBrokers.brokerFor(Integer.parseInt(resortId), pools.size());
        } catch (NumberFormatException e) {
            throw new IOException("Invalid resort id: " + resortId, e);
        }
    }

    @Override
    public void close() {
        for (ChannelPool pool : pools) {
            pool.close();
        }
    }
}
