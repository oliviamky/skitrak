#!/usr/bin/env python3
"""Build report tables from one run. CSV blanks and JSON nulls mean unavailable."""
import csv
import json
import re
import sys
from collections import defaultdict, deque
from pathlib import Path

DISK_UNITS = {"r/s":"IOPS", "rkB/s":"KiB/s", "r_await":"ms", "w/s":"IOPS", "wkB/s":"KiB/s",
              "w_await":"ms", "aqu-sz":"requests", "%util":"%"}


def delta(old, new):
    if old is not None and new is not None and new >= old:
        return new - old


def ratio(n, d):
    if n is not None and d is not None and d > 0:
        return n / d


def present(value):
    return value not in (None, "")


def fmt(value):
    if value is None:
        return "N/A"
    return str(value) if isinstance(value, int) else f"{value:.6g}"


def save(path, rows, fields=None):
    if rows or fields:
        with path.open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=fields or rows[0])
            writer.writeheader()
            writer.writerows(rows)


def peaks(rows, keys):
    return {key: max((float(r[key]) for r in rows if present(r.get(key))), default=None)
            for key in keys}


def mean(rows, key, weight=None):
    total = weights = 0
    for row in rows:
        value = row.get(key)
        w = row.get(weight) if weight else 1
        if present(value) and present(w) and float(w) > 0:
            total += float(value) * float(w)
            weights += float(w)
    return ratio(total, weights)


def lines(path):
    if path.is_file():
        with path.open(errors="replace") as stream:
            yield from stream


LOCK_COUNTERS = ("acquireCount", "acquireWaitCount", "timeAcquiringMicros")
# Verified in LockStats::_report in src/mongo/db/concurrency/lock_stats.cpp for these releases.
SPARSE_LOCK_VERSIONS = ("8.0.38", "8.0.40")


def lock_value(sample, name, counter, mode):
    locks = sample.get("locks")
    if not isinstance(locks, dict) or not locks:
        return None
    sparse = sample.get("version") in SPARSE_LOCK_VERSIONS
    resource = locks.get(name, {})
    if not isinstance(resource, dict) or (name in locks and not resource):
        return None
    modes = resource.get(counter, {})
    if not isinstance(modes, dict):
        return None
    value = modes.get(mode, 0 if sparse else None)
    return value if type(value) is int and value >= 0 else None


def interval_status(before, after, cadence_ms):
    if not before or not after:
        return "missing_sample"
    if any(type(s.get(k)) is not int for s in (before, after) for k in ("ts", "pid", "uptimeMs")):
        return "missing_field"
    if after["pid"] != before["pid"] or after["uptimeMs"] < before["uptimeMs"]:
        return "process_restart"
    elapsed = after["ts"] - before["ts"]
    if elapsed <= 0:
        return "timestamp_discontinuity"
    if cadence_ms and elapsed >= 2 * cadence_ms:
        return "sampling_gap"
    return "ok"


def lock_analysis(root, samples, problems):
    config = dict(line.strip().split("=", 1) for line in lines(root / "config.txt") if "=" in line)
    cadence = int(config.get("SAMPLE_SEC", 0)) * 1000
    scopes = set()
    for sample in samples:
        resources = (sample or {}).get("locks")
        if not isinstance(resources, dict) or not resources:
            problems.add("Missing MongoDB locks sample")
            continue
        for name, resource in resources.items():
            modes = set("rRwW") if sample.get("version") in SPARSE_LOCK_VERSIONS else set()
            if isinstance(resource, dict):
                for key in LOCK_COUNTERS:
                    if isinstance(resource.get(key), dict):
                        modes.update(resource[key])
            scopes.update((name, mode) for mode in modes)

    intervals = [(a, b, interval_status(a, b, cadence)) for a, b in zip(samples, samples[1:])]
    finals = [i for i, s in enumerate(samples) if s and s.get("final") is True]
    finished = bool(intervals) and finals == [len(samples) - 1]
    if not finished:
        problems.add("Incomplete MongoDB sampling window")
    groups, output = {}, []
    for name, mode in sorted(scopes):
        rows = []
        for index, (a, b, status) in enumerate(intervals, 2):
            changes = dict.fromkeys(LOCK_COUNTERS)
            if status == "ok":
                for key in LOCK_COUNTERS:
                    old, new = lock_value(a, name, key, mode), lock_value(b, name, key, mode)
                    if old is not None and new is not None and new < old:
                        status = "counter_reset"
                        changes = dict.fromkeys(LOCK_COUNTERS)
                        break
                    changes[key] = delta(old, new)
                if status == "ok" and None in changes.values():
                    status = "missing_field"
            seconds = ((b["ts"] - a["ts"]) / 1000 if a and b and
                       all(type(s.get("ts")) is int for s in (a, b)) else None)
            rows.append(dict(sample=index, ts=(b or {}).get("ts"), seconds=seconds, lock=name, mode=mode,
                             status=status, **changes, averageWaitMicros=ratio(
                                 changes["timeAcquiringMicros"], changes["acquireWaitCount"])))
        output.extend(rows)
        reasons = sorted({r["status"] for r in rows} - {"ok"})
        if not finished:
            reasons.append("incomplete_window")
        if reasons:
            problems.add("Incomplete MongoDB lock statistics: " + ", ".join(reasons))

        def total(key):
            values = [r[key] for r in rows]
            return sum(values) if finished and None not in values else None

        acquisitions, waits, micros = map(total, LOCK_COUNTERS)
        rate = ratio(waits, acquisitions)
        groups[name + "." + mode] = dict(
            status=", ".join(reasons) or "ok", acquisitions=acquisitions, waits=waits,
            totalWaitMicros=micros, contentionPct=100 * rate if rate is not None else None,
            averageWaitMicrosPerAcquisition=ratio(micros, acquisitions),
            averageWaitMicros=ratio(micros, waits), averageWaitMicrosPerContendedAcquisition=ratio(micros, waits),
            peakIntervalWaitMicros=max(r["timeAcquiringMicros"] for r in rows) if micros is not None else None,
            peakIntervalMeanMicros=peaks(rows, ["averageWaitMicros"])["averageWaitMicros"]
            if waits is not None and micros is not None else None,
            observedIntervals=sum(r["acquireWaitCount"] is not None for r in rows),
            timedWaits=waits if micros is not None else None)
    output.sort(key=lambda r: (r["sample"], r["lock"], r["mode"]))
    save(root / "mongodb-locks.csv", output,
         ("sample", "ts", "seconds", "lock", "mode", "status", *LOCK_COUNTERS, "averageWaitMicros"))
    audit = sampling_audit(samples, intervals, finals, cadence, finished, output)
    return groups, audit, wiredtiger_lock_waits(samples, intervals, finished)


def sampling_audit(samples, intervals, finals, cadence, finished, lock_rows):
    elapsed = [b["ts"] - a["ts"] for a, b, status in intervals if status == "ok"]
    audit = dict(inputRows=len(samples), intervals=len(intervals), continuousIntervals=len(elapsed),
                 finalSampleRows=[i + 1 for i in finals], cadenceMs=cadence or None,
                 minIntervalMs=min(elapsed, default=None), maxIntervalMs=max(elapsed, default=None),
                 pids=sorted({s["pid"] for s in samples if s and type(s.get("pid")) is int}),
                 firstTimestampMs=(samples[0] or {}).get("ts") if samples else None,
                 lastTimestampMs=(samples[-1] or {}).get("ts") if samples else None,
                 firstUptimeMs=(samples[0] or {}).get("uptimeMs") if samples else None,
                 lastUptimeMs=(samples[-1] or {}).get("uptimeMs") if samples else None)
    audit["lockSamples"] = sum(isinstance((s or {}).get("locks"), dict) and bool(s["locks"]) for s in samples)
    audit["lockCounterResetSampleRows"] = sorted({r["sample"] for r in lock_rows if r["status"] == "counter_reset"})
    audit["samplingWindowComplete"] = finished and len(elapsed) == len(intervals) and audit["lockSamples"] == len(samples)
    # Gauges (active connections, bytes in cache, etc.) may legitimately decrease.
    paths = [("connections", "totalCreated"), ("query",), ("readCommands",),
             *(("writes", k) for k in ("insert", "update", "delete")),
             *(("cache", k) for k in ("pages requested from the cache", "pages read into cache",
                                      "modified pages evicted", "unmodified pages evicted"))]
    other_counters = {}
    for path in paths:
        values = []
        for sample in samples:
            value = sample
            for key in path:
                value = value.get(key) if isinstance(value, dict) else None
            values.append(value if type(value) is int and value >= 0 else None)
        other_counters[".".join(path)] = dict(
            missingSampleRows=[i for i, v in enumerate(values, 1) if v is None],
            decreasesAtSampleRows=[i for i, (a, b) in enumerate(zip(values, values[1:]), 2)
                                   if a is not None and b is not None and b < a])
    audit["otherCumulativeCounters"] = other_counters
    return audit


def wiredtiger_lock_waits(samples, intervals, finished):
    # The A3 collector normally retains wiredTiger.cache only. A missing WT lock
    # statistic has no sparse-zero guarantee. Use only explicitly sampled timers.
    wt_sections = [((s or {}).get("wiredTiger") or {}).get("lock") for s in samples]
    wt_names = sorted({k for section in wt_sections if isinstance(section, dict)
                       for k in section if "wait" in k.lower() and k.endswith("(usecs)")})
    wt = {}
    for key in wt_names:
        changes, issues = [], set()
        for i, (_, _, status) in enumerate(intervals):
            old, new = [(section or {}).get(key) for section in wt_sections[i:i+2]]
            if status != "ok":
                issues.add(status)
            elif not all(type(v) is int and v >= 0 for v in (old, new)):
                issues.add("missing_field")
            elif new < old:
                issues.add("counter_reset")
            else:
                changes.append(new - old)
        if not finished:
            issues.add("incomplete_window")
        wt[key] = dict(status=", ".join(sorted(issues)) or "ok",
                       totalWaitMicros=None if issues else sum(changes),
                       peakIntervalWaitMicros=None if issues else max(changes))
    return dict(samplesWithLockSection=sum(isinstance(v, dict) for v in wt_sections),
                status="reported" if wt else "not_collected", counters=wt)


def database(root, problems):
    series, samples = [], []
    previous = None
    for line in lines(root / "mongodb-status.jsonl"):
        try:
            current = json.loads(line)
            if not isinstance(current, dict):
                raise ValueError("sample must be an object")
        except ValueError:
            samples.append(None)
            problems.add("Invalid MongoDB sample")
            previous = None
            continue
        samples.append(current)
        old = previous or {}
        if any(type(current.get(k)) is not int for k in ("ts", "pid", "uptimeMs")):
            problems.add("Missing MongoDB sample identity or timestamp")
            previous = None
            continue
        if old and interval_status(old, current, 0) != "ok":
            problems.add("MongoDB restart or timestamp discontinuity")
            old = {}
        previous = current
        seconds = (current["ts"] - old["ts"]) / 1000 if old else None
        cache = current.get("cache") or {}

        def cache_delta(key):
            return delta((old.get("cache") or {}).get(key), cache.get(key))

        requests = cache_delta("pages requested from the cache")
        reads = cache_delta("pages read into cache")
        miss = ratio(reads, requests)
        if miss is not None and miss > 1:
            miss = None
        row = dict(ts=current["ts"], seconds=seconds)
        for key in ("current", "active", "available", "totalCreated"):
            row[key] = (current.get("connections") or {}).get(key)
        # Check each counter before summing so a reset cannot hide behind another counter's growth.
        writes = [delta((old.get("writes") or {}).get(key), (current.get("writes") or {}).get(key))
                  for key in ("insert", "update", "delete")]
        row.update(queriesPerSec=ratio(delta(old.get("query"), current.get("query")), seconds),
                   readCommandsPerSec=ratio(delta(old.get("readCommands"), current.get("readCommands")), seconds),
                   writeOperationsPerSec=ratio(sum(writes), seconds) if None not in writes else None,
                   pagesRequested=requests, pagesRead=reads,
                   wiredTigerCacheHitEstimate=1-miss if miss is not None else None,
                   cacheUtilization=ratio(cache.get("bytes currently in the cache"), cache.get("maximum bytes configured")),
                   modifiedEvicted=cache_delta("modified pages evicted"),
                   unmodifiedEvicted=cache_delta("unmodified pages evicted"))
        series.append(row)
    save(root / "mongodb-intervals.csv", series)
    totals, audit, wt = lock_analysis(root, samples, problems)
    valid = [r for r in series if r["wiredTigerCacheHitEstimate"] is not None]
    miss = ratio(sum(r["pagesRead"] for r in valid), sum(r["pagesRequested"] for r in valid))
    queries = [r for r in series if r["queriesPerSec"] is not None]
    cache_pairs = [r for r in series if r["pagesRequested"] is not None and r["pagesRead"] is not None]
    return dict(version=(previous or {}).get("version"), engine=(previous or {}).get("engine"),
                samples=len(series), lockSampling=audit, locks=totals, wiredTigerInternalLockWait=wt,
                wiredTigerCacheHitEstimate=1-miss if miss is not None else None,
                cacheEstimateIntervals=len(valid), queryIntervals=len(queries),
                cacheCounterIntervals=len(cache_pairs),
                cacheRequests=sum(r["pagesRequested"] for r in cache_pairs) if cache_pairs else None,
                meanCacheUtilization=mean(series, "cacheUtilization"),
                meanReadCommandsPerSec=mean(series, "readCommandsPerSec", "seconds"),
                meanWriteOperationsPerSec=mean(series, "writeOperationsPerSec", "seconds"),
                activeSamples=sum(r.get("active") is not None for r in series),
                meanActiveConnections=mean(series, "active"),
                meanQueriesPerSec=mean(queries, "queriesPerSec", "seconds"),
                peaks=peaks(series, ["current", "active", "queriesPerSec", "readCommandsPerSec",
                                     "writeOperationsPerSec", "cacheUtilization", "wiredTigerCacheHitEstimate"]))


def storage_mapping(root):
    mount = root / "mongodb-filesystem.json"
    chain = root / "mongodb-device-chain.log"
    if not mount.exists() or not chain.exists():
        return None  # Older runs have host-wide iostat only.
    config = dict(line.strip().split("=", 1) for line in lines(root / "config.txt") if "=" in line)
    filesystem = json.loads(mount.read_text())["filesystems"][0]
    disks = {}
    for line in lines(chain):
        fields = line.split()
        if len(fields) < 2 or fields[1] != "disk":
            continue
        serial = fields[2] if len(fields) > 2 else None
        volume = re.fullmatch(r"vol-?([0-9a-f]+)", serial or "", re.I)
        # Inverse lsblk may visit the same disk through multiple partitions.
        disks[fields[0]] = dict(serial=serial, volumeId="vol-" + volume[1] if volume else None)
    return dict(dbPath=config.get("MONGO_DATA_PATH"), pathSource=config.get("MONGO_DATA_PATH_SOURCE"),
                filesystem=filesystem, disks=disks)


def resources(root, problems):
    storage = storage_mapping(root)
    host = list(csv.DictReader(lines(root / "mongodb-resources.csv")))
    for before, after in zip(host, host[1:]):
        after["elapsedMs"] = int(after["ts"]) - int(before["ts"])
    disk = []
    header = stamp = None
    for line in lines(root / "mongodb-disk-io.log"):
        parts = line.split()
        if not parts:
            continue
        if parts[0].rstrip(":") == "Device":
            header = parts[1:]
        elif re.match(r"^\d+[-/]\d+[-/]\d+", parts[0]):
            stamp = line.strip()
            header = None
        elif header and len(parts) == len(header)+1:
            values = dict(zip(header, parts[1:]))
            selected = parts[0] in storage["disks"] if storage else None
            disk.append(dict(timestamp=stamp, device=parts[0], dataDisk=selected,
                             **{k:values.get(k) for k in DISK_UNITS}))
    save(root / "mongodb-disk-io.csv", disk)
    if not any(present(row.get("mongodCpuPct")) for row in host[1:]):
        problems.add("Missing mongod CPU intervals")
    if not any(present(row.get("mongodRssKiB")) for row in host):
        problems.add("Missing mongod RSS samples")
    devices = defaultdict(list)
    for row in disk:
        if row["dataDisk"] is not False:
            devices[row["device"]].append(row)
    if storage:
        for missing in sorted(storage["disks"].keys() - devices.keys()):
            problems.add("Missing iostat data for MongoDB disk " + missing)
    if not devices or any(row[key] is None for rows in devices.values() for row in rows for key in DISK_UNITS):
        problems.add("Missing iostat device samples or required columns")
    # iostat reports equal-length intervals. Weight per-operation latency by IOPS.
    weights = {"r_await": "r/s", "w_await": "w/s"}
    return dict(storage=storage, peaks=peaks(host, ["mongodCpuPct","hostCpuPct","mongodRssKiB"]),
                meanMongodCpuPct=mean(host, "mongodCpuPct", "elapsedMs"),
                meanMongodRssKiB=mean(host, "mongodRssKiB"),
                diskSamples={dev:len(rows) for dev, rows in devices.items()},
                minDiskFreeKiB=min((int(r["diskFreeKiB"]) for r in host if present(r.get("diskFreeKiB"))), default=None),
                diskMeans={dev:{key:mean(rows, key, weights.get(key)) for key in DISK_UNITS}
                           for dev, rows in sorted(devices.items())},
                diskPeaks={dev:peaks(rows, DISK_UNITS) for dev, rows in sorted(devices.items())})


def database_report(root, db, host, app):
    """Use the same values for the report.txt section and the exportable table."""
    rows = []

    def add(metric, scope, unit, avg, peak, note="", waits=None):
        is_lock = metric == "Database lock wait time"
        rows.append(dict(metric=metric, scope=scope, unit=unit, mean=avg, peak=None if is_lock else peak,
                         peakIntervalMean=peak if is_lock else None,
                         waitCount=waits, note=note, totalAcquisitions=None, totalWaitMicros=None,
                         contentionPct=None, averageWaitMicrosPerAcquisition=None,
                         averageWaitMicrosPerContendedAcquisition=None, peakIntervalWaitMicros=None, status=None))

    peak = db["peaks"]
    active = db["activeSamples"]
    add("MongoDB server-side active connections", "connections.active", "connections",
        db["meanActiveConnections"], peak["active"],
        f'{active}/{db["samples"]} samples' if active else "connections.active unavailable")
    add("Queries/sec", "opcounters.query", "queries/s", db["meanQueriesPerSec"], peak["queriesPerSec"],
        f'{db["queryIntervals"]} intervals' if db["queryIntervals"] else "No valid query counter deltas")
    add("Read commands/sec", "metrics.commands", "commands/s", db["meanReadCommandsPerSec"],
        peak["readCommandsPerSec"], "find + aggregate + count + distinct, may overlap Queries/sec")
    add("Write operations/sec", "opcounters.insert + update + delete", "ops/s",
        db["meanWriteOperationsPerSec"], peak["writeOperationsPerSec"], "Server operations received, including failures")
    add("Persisted swipes/sec", "Consumer persistedDeliveries", "swipes/s",
        app["meanPersistedPerSec"], app["writerPeaks"]["persistedPerSec"],
        "Successful deliveries over writer sampling window, including duplicate-key (already persisted) deliveries")

    if not db["locks"]:
        add("Database lock wait time", "serverStatus.locks", "us/wait", None, None, "No lock intervals")
    for scope, lock in sorted(db["locks"].items()):
        waits = lock["waits"]
        note = "Full monitoring window"
        if lock["status"] != "ok":
            note = lock["status"]
        elif lock["acquisitions"] == 0 and waits == 0:
            note = "No acquisitions or waits; rates and averages undefined"
        elif lock["acquisitions"] == 0:
            note = "No acquisitions; per-acquisition metrics undefined"
        elif waits == 0:
            note = "No waits; per-contended-acquisition average undefined"
        add("Database lock wait time", scope, "us/wait", lock["averageWaitMicros"],
            lock["peakIntervalMeanMicros"], note, waits)
        rows[-1].update(totalAcquisitions=lock["acquisitions"], **{k: lock[k] for k in (
            "totalWaitMicros", "contentionPct", "averageWaitMicrosPerAcquisition",
            "averageWaitMicrosPerContendedAcquisition", "peakIntervalWaitMicros", "status")})

    wt = db["wiredTigerInternalLockWait"]
    if not wt["counters"]:
        add("WiredTiger internal lock wait time", "wiredTiger.lock", "us", None, None,
            "No internal lock wait timers in raw samples")
        rows[-1]["status"] = wt["status"]
    for name, timer in wt["counters"].items():
        add("WiredTiger internal lock wait time", name, "us", None, None, timer["status"])
        rows[-1].update(timer)

    hit = db["wiredTigerCacheHitEstimate"]
    if hit is not None:
        note = f'{db["cacheEstimateIntervals"]} valid intervals, weighted by page requests'
    elif not db["cacheCounterIntervals"]:
        note = "Missing or reset WiredTiger page counters"
    elif db["cacheRequests"] == 0:
        note = "No page requests observed"
    else:
        note = "No valid page-read/request ratios"
    add("WiredTiger cache-hit estimate", "wiredTiger.cache", "%",
        hit * 100 if hit is not None else None,
        peak["wiredTigerCacheHitEstimate"] * 100 if hit is not None else None, note)

    add("MongoDB CPU", "mongod", "%", host["meanMongodCpuPct"], host["peaks"]["mongodCpuPct"],
        "100% per CPU core")
    rss, peak_rss = host["meanMongodRssKiB"], host["peaks"]["mongodRssKiB"]
    add("MongoDB memory", "mongod RSS", "MiB", ratio(rss, 1024), ratio(peak_rss, 1024))

    storage = host["storage"]
    if not host["diskMeans"]:
        add("Disk I/O", "iostat", "", None, None, "No device samples")
    for device, values in host["diskMeans"].items():
        volume = storage["disks"][device]["volumeId"] if storage else None
        label = volume or "EBS ID unavailable" if storage else "Host device, dbPath unknown"
        if storage and storage["pathSource"] != "getCmdLineOpts":
            label += ", configured path unverified"
        for key, unit in DISK_UNITS.items():
            avg, maximum = values[key], host["diskPeaks"][device][key]
            note = f'{host["diskSamples"][device]} samples'
            if maximum is None:
                note = "Missing iostat column"
            elif avg is None and key.endswith("_await"):
                note = "No operation-weighted latency available"
            add("Disk I/O", device + " " + key, unit, avg, maximum, label + ", " + note)
    save(root / "database-metrics.csv", rows)

    print("\nDatabase metrics | MongoDB", db["version"] or "unknown", "|", db["engine"] or "unknown engine")
    print("Mean and peak over the monitoring window. N/A = unavailable or undefined.")
    audit = db["lockSampling"]
    print(f'Lock sampling | {audit["lockSamples"]}/{audit["inputRows"]} rows with locks, '
          f'{audit["continuousIntervals"]}/{audit["intervals"]} continuous intervals, PIDs={audit["pids"]}, '
          f'lock counter decreases at sample rows={audit["lockCounterResetSampleRows"]}.')
    print("Lock peak interval wait is the largest interval delta of cumulative wait time (us).")
    if storage:
        fs = storage["filesystem"]
        print(f'dbPath={storage["dbPath"]} ({storage["pathSource"]}) | filesystem={fs["source"]} '
              f'mount={fs["target"]} type={fs["fstype"]}')
        print("Disk I/O covers whole backing disks, including other traffic on shared volumes.")
    for row in rows:
        detail = f'  ({row["note"]})' if row["note"] else ""
        stats = f'mean={fmt(row["mean"])}'
        if row["metric"] == "Database lock wait time":
            stats = (f'acquisitions={fmt(row["totalAcquisitions"])} waits={fmt(row["waitCount"])} '
                     f'totalWaitUs={fmt(row["totalWaitMicros"])} contentionPct={fmt(row["contentionPct"])} '
                     f'us/acquisition={fmt(row["averageWaitMicrosPerAcquisition"])} '
                     f'us/contendedAcquisition={fmt(row["averageWaitMicrosPerContendedAcquisition"])} '
                     f'peakIntervalWaitUs={fmt(row["peakIntervalWaitMicros"])}')
            print(f'{row["metric"]} [{row["scope"]}]  {stats}{detail}')
            continue
        elif row["metric"] == "WiredTiger internal lock wait time":
            stats = f'total={fmt(row["totalWaitMicros"])} peakInterval={fmt(row["peakIntervalWaitMicros"])}'
        else:
            stats += f' peak={fmt(row["peak"])}'
        print(f'{row["metric"]} [{row["scope"]}]  {stats} {row["unit"]}{detail}')
    print(f'Additional server peaks | connections.current={fmt(peak["current"])} '
          f'cacheUtilization={fmt(peak["cacheUtilization"])}')
    print("See database-metrics.csv for the table and mongodb-intervals.csv for the time series.\n")


def values(line):
    return {key:float(value) if "." in value else int(value)
            for key, value in re.findall(r"(\w+)=(-?\d+(?:\.\d+)?)", line)}


def application(root, problems):
    writes, pool, heap = [], [], []
    window = deque()
    best = None
    for line in lines(root / "consumer-journal.log"):
        if "DB_WRITER_SAMPLE " in line:
            row = values(line)
            if writes and row["ts"] == writes[-1]["ts"]:
                continue
            seconds = (row["ts"] - writes[-1]["ts"])/1000 if writes else None
            count = delta(writes[-1]["persistedDeliveries"], row["persistedDeliveries"]) if writes else None
            if writes and (count is None or seconds <= 0):
                window.clear()
                problems.add("Writer counter or clock reset")
            row["seconds"] = seconds
            row["persistedPerSec"] = ratio(count, seconds)
            writes.append(row)
            window.append(row)
            while len(window) > 1 and row["ts"] - window[1]["ts"] >= 30000:
                window.popleft()
            elapsed = (row["ts"] - window[0]["ts"])/1000
            if elapsed >= 30:
                rate = (row["persistedDeliveries"] - window[0]["persistedDeliveries"])/elapsed
                if not best or rate > best["persistedPerSec"]:
                    best = dict(start=window[0]["ts"], end=row["ts"], seconds=elapsed, persistedPerSec=rate)
        elif "DB_POOL_CHECKOUT " in line:
            base, _, waits = line.partition("CONSUMER_TIMING_DB_CHECKOUT_WAIT ")
            success, _, failure = waits.partition("CONSUMER_TIMING_DB_FAILED_CHECKOUT_WAIT ")
            row = values(base)
            for label, part in [("success",success), ("failure",failure)]:
                stats = values(part)
                for key in ("samples","mean","p50","p95","p99"):
                    row[label + "_" + key + ("" if key == "samples" else "Ms")] = stats.get(key)
            pool.append(row)
    for line in lines(root / "client.log"):
        if "CLIENT_HEAP " in line:
            heap.append(values(line))
    save(root / "db-writes.csv", writes)
    save(root / "consumer-pool.csv", pool)
    if heap:
        fields = ("ts", "usedBytes", "committedBytes", "maxBytes")
        save(root / "client-heap.csv", [{key: row.get(key) for key in fields} for row in heap], fields)
    if len(writes) < 2 or not pool or not heap:
        problems.add("Missing DB writer, checkout or client heap samples")
    return dict(writerPeaks=peaks(writes, ["persistedPerSec","bufferUtilization","batchQueueUtilization"]),
                meanPersistedPerSec=mean(writes, "persistedPerSec", "seconds"),
                maxSustainedAtLeast30s=best, consumerPoolCumulative=pool[-1] if pool else None,
                clientHeapPeaks=peaks(heap, ["usedBytes","committedBytes","maxBytes"]))


JVM_RATES = {"processCpuNanos": ("cpuPct", 1e-7), "gcCount": ("gcCollectionsPerSec", 1),
             "gcTimeMs": ("gcMillisPerSec", 1)}
RABBIT_RATES = {"cpuSeconds": ("cpuPct", 100), "readOps": ("readIops", 1),
                "writeOps": ("writeIops", 1), "readBytes": ("readKiBPerSec", 1 / 1024),
                "writeBytes": ("writeKiBPerSec", 1 / 1024), "published": ("publishPerSec", 1),
                "delivered": ("consumePerSec", 1)}


def service_table(root, name, rows, rates, gauges, host=None):
    # The WAR may send the same sample to the journal and catalina.out.
    ordered = sorted({row["ts"]: row for row in rows if "ts" in row}.values(), key=lambda row: row["ts"])
    if not ordered:
        return dict(samples=0)
    for row in ordered:
        for key, val in row.items():
            if val < 0:
                row[key] = None
    previous = None
    scope = ("host",) if host is not None else ()
    fields = ("ts",) + scope + ("seconds",) + tuple(rates) + tuple(gauges) + tuple(value[0] for value in rates.values())
    output = []
    for row in ordered:
        seconds = (row["ts"] - previous["ts"]) / 1000 if previous else None
        if previous and "uptimeSeconds" in row and delta(previous.get("uptimeSeconds"), row["uptimeSeconds"]) is None:
            seconds = None
        sample = {key: row.get(key) for key in fields}
        sample["seconds"] = seconds
        if host is not None:
            sample["host"] = host
        for key, (rate, scale) in rates.items():
            change = delta(previous.get(key), row.get(key)) if seconds else None
            sample[rate] = ratio(change * scale if change is not None else None, seconds)
        output.append(sample)
        previous = row
    save(root / name, output, fields)
    rate_names = [value[0] for value in rates.values()]
    return dict(samples=len(output), mean={key: mean(output, key, "seconds" if key in rate_names else None)
                for key in [*rate_names, *gauges]}, peak=peaks(output, [*rate_names, *gauges]))


def service_resources(root, config):
    heap = ("heapUsedBytes", "heapCommittedBytes", "heapMaxBytes")
    ingest = {}
    for host in config.get("INGEST_SERVERS", "").split():
        files = (root / f"ingest-{host}.log", root / f"ingest-catalina-{host}.log")
        rows = [values(line.split("INGEST_RESOURCES ", 1)[1]) for file in files for line in lines(file)
                if "INGEST_RESOURCES " in line]
        ingest[host] = service_table(root, f"ingest-resources-{host}.csv", rows, JVM_RATES,
                                    ("rssBytes", *heap, "tomcatBusyThreads", "tomcatActiveConnections"), host)

    consumer = []
    for line in lines(root / "consumer-journal.log"):
        if "RESOURCE_TS=" in line and "HeapUsed=" in line:
            sample = values(line)
            sample["ts"] = sample.pop("RESOURCE_TS")
            for source, column in (("HeapUsed", "heapUsedBytes"), ("HeapMax", "heapMaxBytes")):
                if source in sample:
                    sample[column] = int(sample[source] * 1024 * 1024)
            sample["hostCpuPct"] = sample.get("CPU", -1)
            consumer.append(sample)

    client = []
    for line in lines(root / "client.log"):
        if "CLIENT_HEAP " in line:
            sample = values(line.split("CLIENT_HEAP ", 1)[1])
            for source, column in zip(("usedBytes", "committedBytes", "maxBytes"), heap):
                if source in sample:
                    sample[column] = sample[source]
            usage = ratio(sample.get("httpPoolLeased"), sample.get("httpPoolMax"))
            if usage is not None:
                sample["httpPoolUtilizationPct"] = 100 * usage
            client.append(sample)

    # Broker 1 writes rabbitmq-resources.log; extra sharded brokers write rabbitmq-resources-2.log, -3.log, ...
    rabbit_sets = {}
    for suffix in ("",) + tuple(f"-{n}" for n in range(2, 10)):
        log = root / f"rabbitmq-resources{suffix}.log"
        if suffix and not log.exists():
            continue
        rabbit = []
        for line in lines(log):
            if "RABBITMQ_RESOURCES " in line:
                sample = values(line.split("RABBITMQ_RESOURCES ", 1)[1])
                if "deliveredManual" in sample and "deliveredAuto" in sample:
                    sample["delivered"] = sample["deliveredManual"] + sample["deliveredAuto"]
                rabbit.append(sample)
        rabbit_sets[suffix] = rabbit

    extra = {f"rabbitmq{suffix}": service_table(root, f"rabbitmq-resources{suffix}.csv", rows, RABBIT_RATES,
                                                ("rssBytes", "uptimeSeconds"))
             for suffix, rows in rabbit_sets.items() if suffix}
    return dict(ingest=ingest, **extra,
                consumer=service_table(root, "consumer-resources.csv", consumer, JVM_RATES,
                                       ("hostCpuPct", "rssBytes", "heapUsedBytes", "heapMaxBytes")),
                client=service_table(root, "client-resources.csv", client, JVM_RATES,
                                     (*heap, "httpPoolLeased", "httpPoolAvailable", "httpPoolPending",
                                      "httpPoolMax", "httpPoolUtilizationPct")),
                rabbitmq=service_table(root, "rabbitmq-resources.csv", rabbit_sets[""], RABBIT_RATES,
                                       ("rssBytes", "uptimeSeconds")))


def service_report(services):
    rows = [(f"Ingest {host}", service) for host, service in services["ingest"].items()]
    rows.extend((name, services[name.lower()]) for name in ("Consumer", "RabbitMQ", "Client"))
    rows.extend((f"RabbitMQ{key[8:]}", service) for key, service in services.items()
                if key.startswith("rabbitmq-"))
    if not any(service["samples"] for _, service in rows):
        return
    print("\nService resources | mean and peak in monitoring-summary.json and *-resources.csv")
    for name, service in rows:
        if not service["samples"]:
            print(f"{name}: no resource samples")
            continue
        metrics = ", ".join(f"{key}={fmt(value)}" for key, value in service["peak"].items())
        print(f'{name}: {service["samples"]} samples; peaks {metrics}')


def publishers(root, problems):
    config = dict(line.strip().split("=",1) for line in lines(root / "config.txt") if "=" in line)
    snapshots = {}
    for line in lines(root / "producer-snapshots.txt"):
        phase, ip, invocation, count = line.split()
        snapshots[phase, ip] = invocation, int(count)
    counts = {}
    for ip in config.get("INGEST_SERVERS", "").split():
        start, before = snapshots.get(("before",ip), (None,None))
        end, after = snapshots.get(("after",ip), (None,None))
        counts[ip] = delta(before, after) if start and start == end else None
        sources = (root / f"ingest-{ip}.log", root / f"ingest-catalina-{ip}.log")
        if not any("PUBLISHER_METRICS" in line for source in sources for line in lines(source)):
            problems.add("Missing publisher journal for " + ip)
    total = None
    if counts and None not in counts.values() and len(counts) == int(config["INGEST_COUNT"]):
        total = sum(counts.values())
    else:
        problems.add("Incomplete producer snapshots or changed JVM")
    return dict(confirmedByHost=counts, confirmed=total)


def main(root):
    problems = set()
    config = dict(line.strip().split("=", 1) for line in lines(root / "config.txt") if "=" in line)
    summary = dict(mongodb=database(root, problems), resources=resources(root, problems),
                   application=application(root, problems), producers=publishers(root, problems),
                   serviceResources=service_resources(root, config), problems=sorted(problems))
    with (root / "monitoring-summary.json").open("w") as out:
        json.dump(summary, out, indent=2, allow_nan=False)
        out.write("\n")
    print("Monitoring window includes client startup, load, drain and enabled Metrics API stages.")
    print("Producer confirmed count:", summary["producers"]["confirmed"])
    database_report(root, summary["mongodb"], summary["resources"], summary["application"])
    print("Writer peaks:", summary["application"]["writerPeaks"])
    print("Maximum sustained persisted deliveries/s (>=30s):", summary["application"]["maxSustainedAtLeast30s"])
    service_report(summary["serviceResources"])
    print("See monitoring-summary.json and CSVs. Null or blank = unavailable.")
    for problem in sorted(problems):
        print("INCOMPLETE:", problem)
    return int(bool(problems))


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))
