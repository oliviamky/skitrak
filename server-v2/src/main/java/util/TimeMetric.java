package util;

import java.util.Locale;

public class TimeMetric {
    private static final int SUB_BUCKET_BITS = 6;
    private static final int SUB_BUCKETS = 1 << SUB_BUCKET_BITS;
    private static final int EXPONENT_COUNT = Long.SIZE - 1;
    private final long[] buckets = new long[1 + EXPONENT_COUNT * SUB_BUCKETS];
    private long count;
    private double totalNs;
    private long maxNs;

    public void record(long startNs, long endNs) {
        recordDuration(endNs - startNs);
    }

    public synchronized void recordDuration(long durationNs) {
        if (durationNs < 0) return;
        buckets[bucketIndex(durationNs)]++;
        count++;
        totalNs += durationNs;
        maxNs = Math.max(maxNs, durationNs);
    }

    private static int bucketIndex(long ns) {
        if (ns == 0) return 0;
        int exponent = Long.SIZE - 1 - Long.numberOfLeadingZeros(ns);
        int shift = Math.max(0, exponent - SUB_BUCKET_BITS);
        long base = 1L << (exponent - shift);
        return 1 + exponent * SUB_BUCKETS + (int) ((ns >>> shift) - base);
    }

    private long percentile(double p) {
        long rank = (long) Math.ceil(p * count);
        long seen = 0;
        for (int i = 0; i < buckets.length; i++) {
            seen += buckets[i];
            if (seen < rank) continue;
            if (i == 0) return 0;
            int exponent = (i - 1) / SUB_BUCKETS;
            int offset = (i - 1) % SUB_BUCKETS;
            int shift = Math.max(0, exponent - SUB_BUCKET_BITS);
            long base = 1L << (exponent - shift);
            long upper = ((base + offset) << shift) | ((1L << shift) - 1);

            return Math.min(maxNs, upper);
        }

        throw new IllegalStateException("Histogram count mismatch");
    }

    public String summary(String name) {
        return summaryWithLabel("CONSUMER_TIMING_" + name);
    }

    public synchronized String summaryWithLabel(String name) {
        if (count == 0) {
            return String.format(Locale.US, "%s samples=0", name);
        }

        return String.format(Locale.US, "%s samples=%d mean=%.4f ms "
                        + "p50=%.4f ms p95=%.4f ms p99=%.4f ms", name, count, totalNs / count / 1_000_000.0,
                percentile(0.50) / 1_000_000.0, percentile(0.95) / 1_000_000.0, percentile(0.99) / 1_000_000.0);
    }
}