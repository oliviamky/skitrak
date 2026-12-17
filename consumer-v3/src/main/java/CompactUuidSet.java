import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

final class CompactUuidSet {

    private static final int STRIPES = 256;

    private final Shard[] shards = new Shard[STRIPES];
    private final AtomicLong size = new AtomicLong();

    CompactUuidSet() {
        for (int i = 0; i < STRIPES; i++) {
            shards[i] = new Shard();
        }
    }

    // Mix bits to distribute UUIDs across shards and slots.
    static long mix(long x) {
        x = (x ^ (x >>> 30)) * 0xbf58476d1ce4e5b9L;
        x = (x ^ (x >>> 27)) * 0x94d049bb133111ebL;
        return x ^ (x >>> 31);
    }

    private static long hash(long hi, long lo) {
        return mix(
                mix(hi) ^ Long.rotateLeft(mix(lo), 29)
        );
    }

    private Shard shard(long hash) {
        return shards[(int) hash & (STRIPES - 1)];
    }

    Object lockFor(UUID id) {
        return shard(hash(
                id.getMostSignificantBits(),
                id.getLeastSignificantBits()
        ));
    }

    boolean contains(UUID id) {
        long hi = id.getMostSignificantBits();
        long lo = id.getLeastSignificantBits();
        long h = hash(hi, lo);

        Shard s = shard(h);

        synchronized (s) {
            return s.used[s.find(hi, lo, h)] != 0;
        }
    }

    boolean add(UUID id) {
        long hi = id.getMostSignificantBits();
        long lo = id.getLeastSignificantBits();
        long h = hash(hi, lo);

        Shard s = shard(h);

        synchronized (s) {
            int i = s.find(hi, lo, h);

            // Already processed.
            if (s.used[i] != 0) {
                return false;
            }

            // Resize at 75% occupancy.
            if (s.n >= s.used.length - s.used.length / 4) {
                s.grow();
                i = s.find(hi, lo, h);
            }

            s.insert(i, hi, lo);
            size.incrementAndGet();

            return true;
        }
    }

    long size() {
        return size.get();
    }

    // Primitive array payload size, excluding object headers.
    long arrayBytes() {
        long n = 0;

        for (Shard s : shards) {
            synchronized (s) {
                n += 17L * s.used.length;
            }
        }

        return n;
    }

    private static final class Shard {

        long[] high = new long[16];
        long[] low = new long[16];
        byte[] used = new byte[16];

        int n;

        // Linear probing.
        int find(long hi, long lo, long h) {
            int mask = used.length - 1;
            int i = (int) (h >>> 8) & mask;

            while (used[i] != 0
                    && (high[i] != hi || low[i] != lo)) {

                i = (i + 1) & mask;
            }

            return i;
        }

        void insert(int i, long hi, long lo) {
            high[i] = hi;
            low[i] = lo;
            used[i] = 1;
            n++;
        }

        // Double capacity and rehash existing UUIDs.
        void grow() {
            int cap = used.length;

            if (cap >= (1 << 29)) {
                throw new IllegalStateException(
                        "capacity limit");
            }

            long[] nh = new long[cap * 2];
            long[] nl = new long[cap * 2];
            byte[] nu = new byte[cap * 2];

            int mask = nu.length - 1;

            for (int i = 0; i < cap; i++) {

                if (used[i] != 0) {

                    long hi = high[i];
                    long lo = low[i];

                    int j = (int) (hash(hi, lo) >>> 8)
                            & mask;

                    while (nu[j] != 0) {
                        j = (j + 1) & mask;
                    }

                    nh[j] = hi;
                    nl[j] = lo;
                    nu[j] = 1;
                }
            }

            high = nh;
            low = nl;
            used = nu;
        }
    }
}
