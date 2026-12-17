import util.SwipeBson;
import model.QueueMessage;
import util.TimeMetric;

import java.util.Set;
import java.util.Map;
import java.util.HashMap;
import org.bson.Document;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class Aggregator {
    private static final ConcurrentHashMap<String, Long> skierVertical = new ConcurrentHashMap<>(); //key:resort:day:skier
    private static final ConcurrentHashMap<String, TopN> resortLeaderBoards = new ConcurrentHashMap<>(); //key:resort:day
    private static final CompactUuidSet processedEventIds = new CompactUuidSet();
    private static final Set<String> pendingBroadcastIds = ConcurrentHashMap.newKeySet();
    private static final AtomicLong swipesProcessed = new AtomicLong(0);
    private static final ConcurrentHashMap<String, Object> resortLocks = new ConcurrentHashMap<>();
    private final AtomicLong recoveryStarted = new AtomicLong();
    private final AtomicLong recoveryCompleted = new AtomicLong();
    private final AtomicLong aggregationFailures = new AtomicLong();
    private final TimeMetric verticalUpdateTime = new TimeMetric();
    private final TimeMetric topNUpdateTime = new TimeMetric();
    private final TimeMetric resortLockWaitTime = new TimeMetric();

    public boolean processEvent(QueueMessage msg) {
        if (msg == null) {
            throw new IllegalArgumentException("Null swipe message");
        }
        String eventId = msg.getEventID(), resortId = msg.getResortID();
        String dayId = msg.getDayID(), skierId = msg.getSkierID();
        long vertical = msg.getVertical();
        if (eventId == null || eventId.isEmpty() || resortId == null || dayId == null || skierId == null || vertical <= 0) {
            throw new IllegalArgumentException("Invalid swipe event");
        }
        UUID eventUuid = UUID.fromString(eventId);
        Object lock = resortLocks.computeIfAbsent(resortId, k -> new Object());
        boolean changed;
        long verticalDurationNs;
        long topNStartNs;
        long topNEndNs;
        long lockWaitStartNs = System.nanoTime();
        long lockWaitEndNs;
        synchronized (lock) {
            lockWaitEndNs = System.nanoTime();
            synchronized (processedEventIds.lockFor(eventUuid)) {
                if (processedEventIds.contains(eventUuid)) {
                    return pendingBroadcastIds.contains(eventId);
                }
                String skierKey = resortId + ":" + dayId + ":" + skierId, leaderboardKey = resortId + ":" + dayId;
                try {
                    TopN topN = resortLeaderBoards.computeIfAbsent(leaderboardKey, key -> new TopN(resortId, dayId));
                    long verticalStartNs = System.nanoTime();
                    long previousVertical = skierVertical.getOrDefault(skierKey, 0L);
                    long totalVertical = Math.addExact(previousVertical, vertical), verticalCalcEndNs = System.nanoTime();
                    topNStartNs = System.nanoTime();
                    changed = topN.update(resortId, dayId, skierId, totalVertical);
                    topNEndNs = System.nanoTime();
                    long verticalWriteStartNs = System.nanoTime();
                    skierVertical.put(skierKey, totalVertical);
                    long verticalWriteEndNs = System.nanoTime();
                    verticalDurationNs = (verticalCalcEndNs - verticalStartNs) + (verticalWriteEndNs - verticalWriteStartNs);
                    if (changed) {
                        pendingBroadcastIds.add(eventId);
                    }
                    processedEventIds.add(eventUuid);
                    swipesProcessed.incrementAndGet();
                } catch (RuntimeException e) {
                    aggregationFailures.incrementAndGet();
                    throw e;
                }
            }
        }
        try {
            resortLockWaitTime.record(lockWaitStartNs, lockWaitEndNs);
            verticalUpdateTime.recordDuration(verticalDurationNs);
            topNUpdateTime.record(topNStartNs, topNEndNs);
        } catch (RuntimeException e) {
            System.err.println("Failed to record aggregation metrics: " + e);
        }
        return changed;
    }

    public static void markConfirmed(String eventId){
        pendingBroadcastIds.remove(eventId);
    }

    public TopN getLeaderboard(String resortId, String dayId) {
        return resortLeaderBoards.get(resortId + ":" + dayId);
    }

    // Called only at startup, before RabbitMQ intake. Restore all skiers, not just prior Top 100.
    public void restore(Document d) {
        String resort = SwipeBson.stringId(d, "resortID"), day = SwipeBson.stringId(d, "dayID"), skier = SwipeBson.stringId(d, "skierID");
        UUID id = SwipeBson.uuid(d);
        long vertical = ((Number) d.get("vertical")).longValue();
        if (resort == null || day == null || skier == null || vertical <= 0)
            throw new IllegalArgumentException("Invalid persisted swipe");
        if (!processedEventIds.add(id)) throw new IllegalStateException("Duplicate persisted UUID");
        String key = resort + ":" + day + ":" + skier;
        long total = Math.addExact(skierVertical.getOrDefault(key, 0L), vertical);
        skierVertical.put(key, total);
        resortLeaderBoards.computeIfAbsent(resort + ":" + day, k -> new TopN(resort, day))
                .update(resort, day, skier, total);
    }

    // Caller must hold the checkpoint gate and confirm all admitted work completed.
    public Map<String, TopN> getAllLeaderboards() {
        return new HashMap<>(resortLeaderBoards);
    }

    public long getProcessedCount() {
        return swipesProcessed.get();
    }

    public long getAggregationFailures() {
        return aggregationFailures.get();
    }

    public String verticalTimingSummary() {
        return verticalUpdateTime.summary("SKIER_VERTICAL");
    }

    public String topNTimingSummary() {
        return topNUpdateTime.summary("TOPN");
    }

    public String resortLockTimingSummary() {
        return resortLockWaitTime.summary("RESORT_LOCK_WAIT");
    }

    public static void printMemoryStats() {
        Runtime runtime = Runtime.getRuntime();
        long heapUsed = runtime.totalMemory() - runtime.freeMemory();
        long heapMax = runtime.maxMemory();
        double usedMB = heapUsed / 1024.0 / 1024.0;
        double maxMB = heapMax / 1024.0 / 1024.0;
        double usagePercent = heapUsed * 100.0 / heapMax;

        System.out.printf("[ConsumerMemory] " + "heapUsed=%.2f MB, " + "heapMax=%.2f MB, " + "usage=%.2f%%, " +
                        "processed=%d, " + "eventIds=%d, " + "skierKeys=%d, " + "pendingBroadcastIds=%d, " +
                        "leaderboards=%d%n", usedMB, maxMB, usagePercent, swipesProcessed.get(),
                processedEventIds.size(), skierVertical.size(), pendingBroadcastIds.size(), resortLeaderBoards.size());
    }

}
