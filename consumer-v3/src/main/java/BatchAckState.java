import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.RecoveryAwareChannelN;

import java.io.IOException;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

public final class BatchAckState {
    private enum State { PENDING, SUCCESS, FAILED }

    // The physical delegate is immutable for one connection/channel generation.
    public static final class Epoch {
        final Channel channel;
        final long offset;
        Epoch(Channel channel, long offset) {
            this.channel = channel;
            this.offset = offset;
        }
    }

    private final Supplier<Epoch> current;
    private final int batchSize, prefetch;
    private final AtomicLong ackCalls, consumedTotal;
    private final Consumer<String> fatal;
    private final TreeMap<Long, State> pending = new TreeMap<>();
    private Epoch epoch;
    private long nextTag;
    private boolean uncertain;
    private long generations, staleDeliveries, staleCompletions, sendFailures, nackCalls, multiAckCalls;
    private int peakTracked, maxAckBatch;

    public BatchAckState(Channel channel, int batchSize, int prefetch, AtomicLong ackCalls,
                  AtomicLong consumedTotal, Consumer<String> fatal) {
        this(source(channel), batchSize, prefetch, ackCalls, consumedTotal, fatal);
    }

    // Test seam: synthetic physical channels exercise the same state machine.
    public BatchAckState(Supplier<Epoch> current, int batchSize, int prefetch, AtomicLong ackCalls,
                  AtomicLong consumedTotal, Consumer<String> fatal) {
        if (batchSize < 1 || batchSize > prefetch) throw new IllegalArgumentException("Invalid ACK batch size");
        this.current = current;
        this.batchSize = batchSize;
        this.prefetch = prefetch;
        this.ackCalls = ackCalls;
        this.consumedTotal = consumedTotal;
        this.fatal = fatal;
    }

    private static Supplier<Epoch> source(Channel channel) {
        if (!(channel instanceof AutorecoveringChannel)) {
            throw new IllegalArgumentException("Expected RabbitMQ autorecovering channel");
        }
        AutorecoveringChannel wrapper = (AutorecoveringChannel) channel;
        return () -> {
            RecoveryAwareChannelN delegate = (RecoveryAwareChannelN) wrapper.getDelegate();
            return new Epoch(delegate, delegate.getActiveDeliveryTagOffset());
        };
    }

    private void refresh() {
        Epoch latest = current.get();
        if (epoch == null || epoch.channel != latest.channel) {
            if (epoch != null) generations++;
            epoch = latest;
            pending.clear();
            nextTag = latest.offset + 1;
            uncertain = false;
        }
    }

    // RabbitMQ dispatches deliveries in order within a physical channel.
    synchronized boolean register(long tag) {
        refresh();
        if (tag <= epoch.offset || !epoch.channel.isOpen() || uncertain) {
            staleDeliveries++;
            return false;
        }
        if (tag != nextTag || pending.size() >= prefetch) {
            failInvariant("Unexpected delivery tag or prefetch overflow: " + tag + ", expected " + nextTag);
        }
        pending.put(tag, State.PENDING);
        nextTag++;
        peakTracked = Math.max(peakTracked, pending.size());
        return true;
    }

    synchronized void complete(long tag, boolean success) throws IOException {
        refresh();
        if (tag <= epoch.offset || !epoch.channel.isOpen() || uncertain) {
            staleCompletions++;
            return;
        }
        if (pending.get(tag) != State.PENDING) failInvariant("Unknown or duplicate completion: " + tag);
        if (batchSize == 1) {
            send(tag, 1, false, success);
            pending.remove(tag);
        } else {
            pending.put(tag, success ? State.SUCCESS : State.FAILED);
            drain(false);
        }
    }

    synchronized void preserveForRecovery(long tag) {
        uncertain = true;
        fatal.accept("Unconfirmed valid delivery requires recovery: " + tag);
    }

    synchronized void flush() throws IOException {
        refresh();
        if (batchSize > 1 && !uncertain && epoch.channel.isOpen()) drain(true);
    }

    private void drain(boolean force) throws IOException {
        while (!pending.isEmpty()) {
            Map.Entry<Long, State> first = pending.firstEntry();
            if (first.getValue() == State.PENDING) return;
            if (first.getValue() == State.FAILED) {
                send(first.getKey(), 1, false, false);
                pending.pollFirstEntry();
                continue;
            }
            int count = 0;
            long last = first.getKey();
            boolean failedNext = false;
            Iterator<Map.Entry<Long, State>> it = pending.entrySet().iterator();
            while (it.hasNext() && count < batchSize) {
                Map.Entry<Long, State> entry = it.next();
                if (entry.getValue() != State.SUCCESS) {
                    failedNext = entry.getValue() == State.FAILED;
                    break;
                }
                last = entry.getKey();
                count++;
            }
            if (count < batchSize && !force && !failedNext) return;
            send(last, count, count > 1, true);
            pending.headMap(last, true).clear();
        }
    }

    private void failInvariant(String message) {
        uncertain = true;
        fatal.accept(message);
        throw new IllegalStateException(message);
    }

    private void send(long tag, int count, boolean multiple, boolean success) throws IOException {
        // Never send through the wrapper: it might already point to a new generation.
        Channel physical = epoch.channel;
        try {
            if (success) physical.basicAck(tag, multiple);
            else physical.basicNack(tag, false, false);
        } catch (IOException | RuntimeException e) {
            uncertain = true;
            sendFailures++;
            ShutdownSignalException reason = physical.getCloseReason();
            // A hard connection shutdown is handled by the existing automatic recovery.
            // An open channel with an uncertain write, or a protocol/channel error, is not.
            if (current.get().channel == physical && (reason == null || !reason.isHardError())) {
                fatal.accept("Uncertain ACK/NACK on channel " + physical.getChannelNumber());
            }
            throw e;
        }
        if (success) {
            ackCalls.incrementAndGet();
            consumedTotal.addAndGet(count);
            if (multiple) multiAckCalls++;
            maxAckBatch = Math.max(maxAckBatch, count);
        } else {
            nackCalls++;
        }
    }

    synchronized boolean isDrained() { return !uncertain && pending.isEmpty() && epoch != null && epoch.channel.isOpen(); }
    synchronized int tracked() { return pending.size(); }
    synchronized int peakTracked() { return peakTracked; }
    synchronized long generations() { return generations; }
    synchronized long staleDeliveries() { return staleDeliveries; }
    synchronized long staleCompletions() { return staleCompletions; }
    synchronized long sendFailures() { return sendFailures; }
    synchronized long nackCalls() { return nackCalls; }
    synchronized long multiAckCalls() { return multiAckCalls; }
    synchronized int maxAckBatch() { return maxAckBatch; }
}