const admin = db.getSiblingDB("admin");

const num = v => v == null ? null : Number(v);

const diff = (a, b) =>
    a == null || b == null || a < b ? null : a - b;

function snapshot() {

    const s = admin.runCommand({serverStatus: 1});

    if (s.ok !== 1) {
        throw Error("serverStatus failed");
    }

    const cache = s.wiredTiger?.cache || {};

    const locks = Object.values(s.locks || {});

    const waits = locks.flatMap(x =>
        Object.values(x.timeAcquiringMicros || {}));

    const commands = s.metrics?.commands || {};

    const reads = ["find", "aggregate", "count", "distinct"]
        .map(k => num(commands[k]?.total));

    return {
        ts: Date.now(),

        readCommands: reads.every(v => v != null)
            ? reads.reduce((a, b) => a + b, 0)
            : null,

        queryOps: num(s.opcounters?.query),

        commandOps: num(s.opcounters?.command),

        active: num(s.connections?.active),

        connections: num(s.connections?.current),

        rssMB: num(s.mem?.resident),

        cacheBytes: num(
            cache["bytes currently in the cache"]),

        requested: num(
            cache["pages requested from the cache"]),

        readPages: num(
            cache["pages read into cache"]),

        lockWaitUs: locks.length
            ? waits.reduce((a, b) => a + Number(b), 0)
            : null
    };
}

let prev = snapshot();

while (true) {

    sleep(5000);

    const cur = snapshot();

    const sec = (cur.ts - prev.ts) / 1000;

    const rate = k => {

        const d = diff(cur[k], prev[k]);

        return d == null ? null : d / sec;
    };

    const requests = diff(cur.requested, prev.requested);

    const misses = diff(cur.readPages, prev.readPages);

    const lockUs = diff(cur.lockWaitUs, prev.lockWaitUs);

    print(JSON.stringify({

        timestamp: new Date(cur.ts).toISOString(),

        intervalSeconds: sec,

        readCommandsPerSec: rate("readCommands"),

        queryOpsPerSec: rate("queryOps"),

        commandOpsPerSec: rate("commandOps"),

        activeConnections: cur.active,

        currentConnections: cur.connections,

        mongoRSS_MB: cur.rssMB,

        cacheBytes: cur.cacheBytes,

        lockWaitMs: lockUs == null
            ? null
            : lockUs / 1000,

        cacheHitEstimate:
            requests > 0 && misses != null && misses <= requests
                ? 1 - misses / requests
                : null
    }));

    prev = cur;
}