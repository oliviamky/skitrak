package util;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

public final class RequestPacer {

    private final long intervalNs;

    private final AtomicLong next =
            new AtomicLong(System.nanoTime());

    public RequestPacer(int rps) {

        if (rps < 0 || rps > 1_000_000_000) {
            throw new IllegalArgumentException("Invalid TARGET_RPS");
        }

        intervalNs = rps == 0
                ? 0
                : (1_000_000_000L + rps - 1) / rps;
    }

    public void acquire() throws InterruptedException {

        if (intervalNs == 0) {
            return;
        }

        if (Thread.interrupted()) {
            throw new InterruptedException();
        }

        long previous, slot;

        do {
            previous = next.get();

            long now = System.nanoTime();

            slot = now - previous >= 0 ? now : previous;

        } while (!next.compareAndSet(
                previous, slot + intervalNs));

        long remaining;

        while ((remaining = slot - System.nanoTime()) > 0) {

            LockSupport.parkNanos(remaining);

            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
        }
    }
}