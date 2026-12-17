#!/usr/bin/env bash
# Run on the MongoDB host, in a private directory unique to this run.
# stdin: monitor URI, bootstrap admin URI, optional fallback URI (one per line).
set -euo pipefail
umask 077
export SAMPLE_SEC="$1" MONGO_PORT="$2"
export MONGO_MONITOR_MODE="${3:-sample}"
exec mongosh --quiet --norc --nodb --eval '
const fs = require("fs");
const [explicit, bootstrap, fallback] = fs.readFileSync(0, "utf8").split("\n");
const saved = require("os").homedir() + "/.skitrak-monitor.uri";
let uri = explicit;
try {
    if (!uri && fs.existsSync(saved)) uri = fs.readFileSync(saved, "utf8").trim();
    const setup = process.env.MONGO_MONITOR_MODE === "setup";
    if (setup && !uri && bootstrap) {
        const adminDb = connect(bootstrap).getSiblingDB("admin");
        const user = "skitrak_monitor";
        if (adminDb.getUser(user)) {
            console.error("skitrak_monitor exists. Supply its MONGO_MONITOR_URI. The password was not changed.");
            quit(1);
        }
        const pwd = require("crypto").randomBytes(32).toString("hex");
        uri = "mongodb://" + user + ":" + pwd + "@127.0.0.1:" + process.env.MONGO_PORT
            + "/admin?directConnection=true&serverSelectionTimeoutMS=5000&socketTimeoutMS=10000";
        adminDb.createUser({user, pwd, roles: [{role:"clusterMonitor", db:"admin"}]});
    }
    if (!uri && !fallback) {
        console.error("No MongoDB monitoring credential. Run setup-mongodb-monitor.sh or set MONGO_MONITOR_URI.");
        quit(1);
    }
    const source = connect(uri || fallback).getSiblingDB("admin");
    const pick = (obj, fields) => Object.fromEntries(fields.map(k =>
        [k, obj?.[k] == null ? null : Number(obj[k])]));
    const period = Number(process.env.SAMPLE_SEC) * 1000;
    for (;;) {
        const final = fs.existsSync("stop");
        const s = source.runCommand({serverStatus:1});
        if (s.ok !== 1 || !s.connections || !s.locks || !s.opcounters) throw Error("serverStatus");
        const locks = {};
        for (const [type, modes] of Object.entries(s.locks)) {
            locks[type] = {};
            for (const key of ["acquireCount","acquireWaitCount","timeAcquiringMicros"]) {
                if (modes[key]) locks[type][key] = pick(modes[key], Object.keys(modes[key]));
            }
        }
        const cache = pick(s.wiredTiger?.cache, ["pages requested from the cache","pages read into cache",
            "bytes currently in the cache","maximum bytes configured","modified pages evicted","unmodified pages evicted"]);
        const reads = ["find","aggregate","count","distinct"].map(k => s.metrics?.commands?.[k]?.total);
        const row = {ts:Date.now(), final, version:s.version, engine:s.storageEngine?.name,
            pid:Number(s.pid), uptimeMs:Number(s.uptimeMillis),
            connections:pick(s.connections, ["current","active","available","totalCreated"]),
            query:s.opcounters.query == null ? null : Number(s.opcounters.query),
            writes:pick(s.opcounters, ["insert","update","delete"]),
            readCommands:reads.every(x => x != null) ? reads.reduce((a,b) => a + Number(b),0) : null,
            locks, cache};
        if (!period) {
            // Save only dbPath. Other command-line options can contain sensitive data.
            row.dbPath = null;
            try {
                const opts = source.runCommand({getCmdLineOpts:1});
                row.dbPath = opts.parsed?.storage?.dbPath ?? null;
            } catch (e) {
                if (e.code !== 13) throw e;
            }
            if (setup && !fs.existsSync(saved)) fs.writeFileSync(saved, uri, {mode:0o600, flag:"wx"});
        }
        print(JSON.stringify(row));
        if (!period || final) break;
        const until = Date.now() + period;
        while (Date.now() < until && !fs.existsSync("stop")) sleep(200);
    }
} catch (error) {
    console.error("MongoDB monitor failed (code " + (error.code ?? "unknown")
        + "). Check MongoDB monitoring credentials and permissions.");
    quit(1);
}
'
