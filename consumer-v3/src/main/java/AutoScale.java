
import com.rabbitmq.client.Channel;
import com.sun.management.OperatingSystemMXBean;
import util.JvmResources;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

public class AutoScale implements AutoCloseable {
    private static final Logger logger = Logger.getLogger(AutoScale.class.getName());
    private static final int RESORT_COUNT = 10;
    private static final int MIN_THREADS = 10;
    private static final long HIGH_BACKLOG = 200;
    private static final long LOW_BACKLOG = 20;
    private static final double HIGH_CPU = 70.0;
    private static final double LOW_CPU = 40.0;
    private static final int SCALE_UP_SAMPLES = 2;
    private static final int SCALE_DOWN_SAMPLES = 6;
    private static final long MONITOR_INTERVAL_SECONDS = 5;
    private static final long COOLDOWN_MS = 30000;
    private final ConsumerPool consumerPool;
    private final List<Channel> monitorChannels;   // one per broker, same order as RabbitBrokers.hosts()
    private final OperatingSystemMXBean osBean = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private final long expectedSwipes = Long.parseLong(System.getenv().getOrDefault("EXPECTED_SWIPES", "0"));
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread thread = new Thread(r, "consumer-autoscaler");
                thread.setDaemon(true);
                return thread;
            });
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private int highSamples = 0;
    private int lowSamples = 0;
    private long lastScaleTime = 0;
    private long previousConsumed = 0;
    private long previousSampleTime = 0;
    private long lastConsumed = 0;
    private long previousBusyNanos;
    private long previousWorkerSampleNs;
    private int idleChecks = 0;
    private final AtomicBoolean summaryPrinted = new AtomicBoolean(false);

    public AutoScale(ConsumerPool consumerPool, List<Channel> monitorChannels) {
        this.consumerPool = consumerPool;
        this.monitorChannels = monitorChannels;
    }

    public void start() {
        if (closed.get()) {
            throw new IllegalStateException("AutoScale already closed");
        }
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException("AutoScale already started");
        }
        previousConsumed = consumerPool.getConsumedTotal();
        previousSampleTime = System.currentTimeMillis();
        previousBusyNanos = consumerPool.getWorkerBusyNanos();
        previousWorkerSampleNs = System.nanoTime();
        consumerPool.logDatabaseSample();
        scheduler.scheduleWithFixedDelay(this::checkAndScale, MONITOR_INTERVAL_SECONDS, MONITOR_INTERVAL_SECONDS,
                TimeUnit.SECONDS);
    }

    private void checkAndScale() {
        if (!started.get() || closed.get()) {
            return;
        }
        try {
            consumerPool.logDatabaseSample();
            long queueDepth = getTotalQueueDepth();
            double cpuUsage = osBean.getSystemCpuLoad() * 100.0;
            Runtime runtime = Runtime.getRuntime();
            double heapUsedMB = (runtime.totalMemory() - runtime.freeMemory()) / 1024.0 / 1024.0;
            double heapMaxMB = runtime.maxMemory() / 1024.0 / 1024.0;
            double consumeRate = calculateConsumeRate();
            int current = consumerPool.getConfiguredThreads();
            double avgActiveWorkers = calculateAverageActiveWorkers();
            double workerUtilization = avgActiveWorkers * 100.0 / current;
            logger.info(String.format("CPU=%.2f%%, QueueReady=%d, " + "HeapUsed=%.2f MB, HeapMax=%.2f MB, "
                            + "ReceivedTotal=%d, ConsumedTotal=%d, " + "ConsumeRate=%.2f msg/s, "
                            + "CoreThreads=%d, PoolSize=%d, ActiveThreads=%d, "
                            + "AvgActiveWorkers=%.2f, WorkerUtilization=%.2f%%, "
                            + "QueuedTasks=%d, CompletedTasks=%d, LargestPoolSize=%d RESOURCE_TS=%d rssBytes=%d",
                    cpuUsage, queueDepth, heapUsedMB, heapMaxMB, consumerPool.getReceivedTotal(),
                    consumerPool.getConsumedTotal(), consumeRate, current, consumerPool.getPoolSize(),
                    consumerPool.getActiveThreads(),
                    avgActiveWorkers, workerUtilization, consumerPool.getQueuedTasks(), consumerPool.getCompletedTasks(),
                    consumerPool.getLargestPoolSize(), System.currentTimeMillis(), JvmResources.rssBytes())
                    + JvmResources.counters());
            Aggregator.printMemoryStats();
            consumerPool.logQueueStats();
            long received = consumerPool.getReceivedTotal();
            long consumed = consumerPool.getConsumedTotal();
            if (queueDepth == 0 && received == consumed && consumed > 0 && consumed == lastConsumed) {
                idleChecks++;
            } else {
                idleChecks = 0;
            }
            lastConsumed = consumed;
            if (idleChecks >= 2 && expectedSwipes > 0 && consumed == expectedSwipes
                    && summaryPrinted.compareAndSet(false, true)) {
                consumerPool.printTimingStats(false);
            }
            if (cpuUsage < 0) {
                logger.warning("CPU metric unavailable");
                highSamples = 0;
                lowSamples = 0;
                return;
            }
            if (!consumerPool.isDynamicScalingEnabled()) {
                return;
            }
            boolean cpuValid = cpuUsage >= 0;
            boolean shouldScaleUp = queueDepth >= HIGH_BACKLOG && cpuUsage < HIGH_CPU;
            boolean shouldScaleDown = cpuValid && queueDepth <= LOW_BACKLOG && cpuUsage <= LOW_CPU;
            if (shouldScaleUp) {
                highSamples++;
                lowSamples = 0;
            } else if (shouldScaleDown) {
                lowSamples++;
                highSamples = 0;
            } else {
                highSamples = 0;
                lowSamples = 0;
            }
            long now = System.currentTimeMillis();
            if (lastScaleTime != 0 && now - lastScaleTime < COOLDOWN_MS) {
                return;
            }
            int effectiveMax = consumerPool.getMaxThreads();
            if (highSamples >= SCALE_UP_SAMPLES && current < effectiveMax) {
                consumerPool.scaleThreads(current + 1);
                lastScaleTime = now;
                highSamples = 0;
                lowSamples = 0;
            } else if (lowSamples >= SCALE_DOWN_SAMPLES && current > MIN_THREADS) {
                consumerPool.scaleThreads(current - 1);
                lastScaleTime = now;
                highSamples = 0;
                lowSamples = 0;
            }
        } catch (Exception e) {
            highSamples = 0;
            lowSamples = 0;
            logger.log(Level.WARNING, "AutoScaler monitoring failed", e);
        }
    }

    private long getTotalQueueDepth() throws IOException {
        long total = 0;
        for (int resortId = 1; resortId <= RESORT_COUNT; resortId++) {
            Channel monitorChannel = monitorChannels.get(RabbitBrokers.brokerFor(resortId, monitorChannels.size()));
            if (!monitorChannel.isOpen()) {
                throw new IOException("Monitoring channel unavailable");
            }
            total += monitorChannel.queueDeclarePassive("resort." + resortId).getMessageCount();
        }
        return total;
    }

    private double calculateAverageActiveWorkers() {
        long now = System.nanoTime(), busy = consumerPool.getWorkerBusyNanos();
        long elapsed = now - previousWorkerSampleNs, busyDelta = busy - previousBusyNanos;
        previousWorkerSampleNs = now;
        previousBusyNanos = busy;

        return elapsed > 0 ? (double) busyDelta / elapsed : 0.0;
    }

    private double calculateConsumeRate() {
        long now = System.currentTimeMillis();
        long current = consumerPool.getConsumedTotal();
        long elapsedMs = now - previousSampleTime;
        if (elapsedMs <= 0) {
            return 0.0;
        }
        double consumeRate = (current - previousConsumed) * 1000.0 / elapsedMs;
        previousConsumed = current;
        previousSampleTime = now;
        return consumeRate;
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        started.set(false);
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    logger.warning("AutoScaler termination timed out");
                }
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public boolean isTerminated() {
        return scheduler.isTerminated();
    }
}
