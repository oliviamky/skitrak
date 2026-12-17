import com.google.gson.Gson;
import model.SkierNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class AsyncLeaderboardBroadcast{
    private final Gson gson = new Gson();
    private final int channelCount;
    private final AtomicReference<AsyncLeaderboardChannelPool> activePool = new AtomicReference<>();
    private final ScheduledExecutorService recoveryExecutor = Executors.newSingleThreadScheduledExecutor();
    private final AtomicBoolean closed = new AtomicBoolean();
    private static final Logger logger = Logger.getLogger(AsyncLeaderboardBroadcast.class.getName());

    public AsyncLeaderboardBroadcast(int channelCount) throws IOException, TimeoutException {
        this.channelCount = channelCount;
        activePool.set(new AsyncLeaderboardChannelPool(channelCount));
        recoveryExecutor.scheduleWithFixedDelay(this::reconnectIfNeeded, 5, 5, TimeUnit.SECONDS);
    }

    public CompletableFuture<Void> publish(String resortId, String dayId, List<SkierNode> rankings) {
        try {
            StringBuilder json = new StringBuilder(1024);
            json.append("{\"resortID\":").append(gson.toJson(resortId))
                    .append(",\"dayID\":").append(gson.toJson(dayId)).append(",\"leaderboard\":[");
            for (int i = 0; i < rankings.size(); i++) {
                SkierNode node = rankings.get(i);
                if (i != 0) json.append(',');
                json.append("{\"rank\":").append(i + 1).append(",\"skierID\":").append(gson.toJson(node.getSkierId()))
                        .append(",\"totalVertical\":").append(node.getTotalVertical()).append('}');
            }
            json.append("],\"serverTimestamp\":").append(gson.toJson(java.time.Instant.now().toString())).append("}");
            byte[] body = json.toString().getBytes(StandardCharsets.UTF_8);
            AsyncLeaderboardChannelPool pool = activePool.get();

            if (closed.get() || pool == null || !pool.isHealthy()) {
                CompletableFuture<Void> failed = new CompletableFuture<>();
                failed.completeExceptionally(new IOException("Publisher connection unavailable"));
                return failed;
            }
            return pool.publish(body);
        } catch (RuntimeException e) {
            CompletableFuture<Void> f = new CompletableFuture<>();
            f.completeExceptionally(e);
            return f;
        }
    }

    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        recoveryExecutor.shutdownNow();
        AsyncLeaderboardChannelPool pool = activePool.getAndSet(null);
        if (pool != null) {
            pool.close();
        }
    }


    private void reconnectIfNeeded() {
        if (closed.get()) {
            return;
        }
        AsyncLeaderboardChannelPool current = activePool.get();
        if (current != null && current.isHealthy()) {
            return;
        }
        try {
            AsyncLeaderboardChannelPool replacement = new AsyncLeaderboardChannelPool(channelCount);
            if (closed.get()) {
                replacement.close();
                return;
            }
            AsyncLeaderboardChannelPool old = activePool.getAndSet(replacement);
            if (old != null) {
                old.close();
            }
            logger.info("Async publisher connection restored");
        } catch (IOException | TimeoutException e) {
            logger.log(Level.WARNING, "Publisher reconnect failed; will retry", e);
        }
    }

}
