
package util;

import java.util.Locale;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.atomic.LongAccumulator;

public final class ConsumerLag {
    private final LongAdder count = new LongAdder();
    private final LongAdder totalMs = new LongAdder();
    private final LongAdder over100Ms = new LongAdder();
    private final LongAdder invalid = new LongAdder();
    private final LongAccumulator maxMs = new LongAccumulator(Long::max, 0);

    public void record(long lagMs) {
        if (lagMs < 0) {
            invalid.increment();
            return;
        }
        count.increment();
        totalMs.add(lagMs);
        maxMs.accumulate(lagMs);
        if (lagMs >= 100) over100Ms.increment();
    }


    public String summary() {
        long n = count.sum();

        if (n == 0) {
            return "CONSUMER_LAG_SUMMARY samples=0, invalid=" + invalid.sum();
        }

        double mean = totalMs.sum() / (double) n;
        double overPercent = over100Ms.sum() * 100.0 / n;

        return String.format(Locale.US,
                "CONSUMER_LAG_SUMMARY samples=%d mean=%.3f ms, "
                        + "max=%d ms, >=100ms=%d (%.2f%%), invalid=%d",
                n, mean, maxMs.get(), over100Ms.sum(),
                overPercent, invalid.sum());
    }

}
