import java.util.Locale;
import java.util.function.LongSupplier;

final class QueueAdmission {
    static final int RESORTS = 10;
    static final long SECOND = 1_000_000_000L;
    enum State { NORMAL, THROTTLED, OPEN, HALF_OPEN }
    static final class Sample {
        final long ready, unacked, consumers;
        final double ackRate, publishRate;
        Sample(long ready, long unacked, long consumers, double ackRate, double publishRate) {
            if (ready < 0 || unacked < 0 || consumers < 0 || !Double.isFinite(ackRate)
                    || !Double.isFinite(publishRate) || ackRate < 0 || publishRate < 0)
                throw new IllegalArgumentException("Invalid queue metrics");
            this.ready = ready; this.unacked = unacked; this.consumers = consumers;
            this.ackRate = ackRate; this.publishRate = publishRate;
        }
    }
    private final double ceiling;
    private final int nodes;
    private final LongSupplier clock;
    private final long staleNs;
    private final Gate global;
    private final Gate[] resort = new Gate[RESORTS];
    private boolean fresh;
    private long lastSample;
    private double lastPending;
    private long admitted, limited, unavailable;

    QueueAdmission(int maxRps, int nodes, int pollSeconds, LongSupplier clock) {
        if (maxRps < 1 || nodes < 1 || pollSeconds < 1 || pollSeconds > 30)
            throw new IllegalArgumentException("Invalid admission configuration");
        this.ceiling = maxRps; this.nodes = nodes; this.clock = clock;
        staleNs = (3L * pollSeconds + 2) * SECOND;
        global = new Gate(maxRps, Math.max(1, maxRps * .25), nodes, clock.getAsLong());
        for (int i = 0; i < RESORTS; i++)
            resort[i] = new Gate(maxRps, Math.max(1, maxRps * .025), nodes, clock.getAsLong());
    }
    synchronized void failed() {
        fresh = false;
        global.resetObservation();
        for (Gate g : resort) g.resetObservation();
    }
    synchronized String update(Sample[] samples) {
        if (samples.length != RESORTS) throw new IllegalArgumentException("Missing queues");
        long ready = 0, unacked = 0;
        int pressured = 0, missing = 0;
        double ack = 0, publish = 0;
        for (Sample s : samples) {
            if (s == null) throw new IllegalArgumentException("Missing queue");
            ready = Math.addExact(ready, s.ready); unacked = Math.addExact(unacked, s.unacked);
            ack += s.ackRate; publish += s.publishRate;
            if (s.ready >= 100 || (s.unacked > 0 && s.ackRate == 0)) pressured++;
            if (s.consumers == 0) missing++;
        }
        long now = clock.getAsLong();
        if (fresh && now - lastSample > staleNs) failed();
        for (int i = 0; i < RESORTS; i++) {
            Sample s = samples[i];
            boolean stalled = s.unacked > 0 && s.ackRate == 0;
            resort[i].observe(s.ready >= 3000 || stalled,
                    s.ready >= 10000 || s.consumers == 0,
                    s.ready <= 1000 && !stalled && s.consumers > 0, s.ackRate, now);
        }
        boolean stalled = unacked > 0 && ack == 0 && pressured >= 2;
        global.observe((ready >= 30000 && pressured >= 2) || stalled,
                ready >= 100000 || missing == RESORTS,
                ready <= 10000 && !stalled && missing < RESORTS, ack, now);
        double pending = (double) ready + unacked;
        double growth = fresh && now > lastSample
                ? (pending - lastPending) / ((now - lastSample) / 1e9) : 0;
        lastPending = pending; lastSample = now; fresh = true;
        StringBuilder log = new StringBuilder(String.format(Locale.ROOT,
                "OVERLOAD global=%s globalRps=%.2f ready=%d unacked=%d publishRate=%.2f ackRate=%.2f backlogGrowthRate=%.2f admitted=%d limited429=%d unavailable503=%d resorts=",
                global.state, global.rate, ready, unacked, publish, ack, growth, admitted, limited, unavailable));
        for (int i = 0; i < RESORTS; i++) {
            log.append(String.format(Locale.ROOT, "%d:%s:%.1f:%d:%d ", i+1,
                    resort[i].state, resort[i].rate, samples[i].ready, samples[i].unacked));
        }
        return log.toString();
    }
    // 0 = accept; 429 = rate limited; 503 = open or telemetry unavailable.
    synchronized int admit(int id) {
        if (id < 1 || id > RESORTS) throw new IllegalArgumentException("Invalid resort");
        long now = clock.getAsLong();
        Gate r = resort[id-1];
        if (!fresh || now - lastSample > staleNs || global.state == State.OPEN || r.state == State.OPEN) {
            unavailable++; return 503;
        }
        global.refill(now); r.refill(now);
        if (global.tokens < 1 || r.tokens < 1) { limited++; return 429; }
        global.tokens--; r.tokens--; admitted++; return 0;
    }
    synchronized State state(int id) { return id == 0 ? global.state : resort[id-1].state; }
    synchronized double rate(int id) { return id == 0 ? global.rate : resort[id-1].rate; }

    private static final class Gate {
        final double max, probe;
        final int nodes;
        State state = State.NORMAL;
        double rate, tokens;
        long refillNs, healthySince;
        int bad;
        boolean healthy, probeAck;
        Gate(double max, double probe, int nodes, long now) {
            this.max = max; this.probe = probe; this.nodes = nodes;
            rate = max; refillNs = now;
        }
        double capacity() { return rate == 0 ? 0 : Math.max(1, rate / nodes * .1); }
        void refill(long now) {
            tokens = Math.min(capacity(), tokens + Math.max(0, now-refillNs) / 1e9 * rate / nodes);
            refillNs = now;
        }
        void set(State next, double r, long now) {
            refill(now); state = next; rate = Math.max(0, Math.min(max, r));
            tokens = Math.min(tokens, capacity());
            if (rate == 0) tokens = 0;
        }
        void resetObservation() { bad = 0; healthy = false; probeAck = false; }
        void observe(boolean pressure, boolean hard, boolean low, double ack, long now) {
            if (hard || (state == State.HALF_OPEN && pressure)) {
                set(State.OPEN, 0, now); resetObservation(); return;
            }
            if (state == State.OPEN) {
                if (!low) { healthy = false; return; }
                if (!healthy) { healthy = true; healthySince = now; }
                if (now - healthySince >= 5 * SECOND) {
                    set(State.HALF_OPEN, probe, now); resetObservation();
                }
                return;
            }
            if (pressure) {
                healthy = false;
                if (bad < 3) bad++;
                if (bad >= 3) {
                    if (ack <= 0) { set(State.OPEN, 0, now); resetObservation(); }
                    else set(State.THROTTLED, Math.min(rate, ack * .90), now);
                }
                return;
            }
            bad = 0;
            if (!low) { healthy = false; return; }
            if (state == State.NORMAL) return;
            if (ack > 0) probeAck = true;
            if (!healthy) { healthy = true; healthySince = now; }
            if (now - healthySince < 5 * SECOND) return;
            if (state == State.HALF_OPEN && !probeAck) return;
            double next = Math.min(max, rate + max * .15);
            set(next >= max ? State.NORMAL : State.THROTTLED, next, now);
            healthySince = now;
        }
    }
}
