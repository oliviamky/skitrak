#!/usr/bin/env bash
# Linux DB host. The SSH control stream closing also stops the two collectors.
set -euo pipefail
umask 077
export LC_ALL=C TZ=UTC S_TIME_FORMAT=ISO S_COLORS=never
period=$1
port=$2
data=$3
for tool in mongosh iostat python3 stdbuf; do
    command -v "$tool" >/dev/null || { echo "Missing $tool (iostat requires sysstat)" >&2; exit 1; }
done
pid=$(systemctl show mongod -p MainPID --value)
[[ $pid =~ ^[1-9][0-9]*$ && -r /proc/$pid/stat ]]
IFS= read -r monitor
IFS= read -r admin
IFS= read -r fallback
if (( period == 0 )); then
    printf '%s\n' "$monitor" "$admin" "$fallback" | bash collect-db-metrics.sh 0 "$port"
    exit
fi
df -Pk "$data" > mongodb-space.log

finish() {
    local result=$?
    trap - EXIT HUP TERM INT
    set +e
    touch stop
    if [[ -n $io_pid ]]; then
        kill "$io_pid" 2>/dev/null
        wait "$io_pid" 2>/dev/null
    fi
    if [[ -n $db_pid ]]; then
        wait "$db_pid" || result=1
    fi
    exit "$result"
}
db_pid='' io_pid=''
trap finish EXIT
trap 'exit 1' HUP TERM INT
printf '%s\n' "$monitor" "$admin" "$fallback" | bash collect-db-metrics.sh "$period" "$port" > mongodb-status.jsonl &
db_pid=$!
unset monitor admin fallback
# -y excludes the since-boot report. Keep every block device and the original headers.
stdbuf -oL iostat -y -d -x -k -t "$period" > mongodb-disk-io.log &
io_pid=$!

python3 - "$pid" "$data" "$period" "$db_pid" "$io_pid" 3<&0 > mongodb-resources.csv <<'PY'
import csv, os, select, sys, time
pid, data, interval = sys.argv[1:4]
collectors = list(map(int, sys.argv[4:]))
hz = os.sysconf("SC_CLK_TCK")
out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow(["ts","mongodCpuPct","hostCpuPct","mongodRssKiB","hostAvailableKiB","diskFreeKiB","diskTotalKiB"])
previous = None
done = False
while True:
    with open("/proc/%s/stat" % pid) as f:
        fields = f.read().rsplit(")", 1)[1].split()
    ticks = int(fields[11]) + int(fields[12])
    rss = int(fields[21]) * os.sysconf("SC_PAGE_SIZE") // 1024
    with open("/proc/stat") as f:
        cpu = list(map(int, f.readline().split()[1:9]))
    total, idle = sum(cpu), cpu[3] + cpu[4]
    with open("/proc/meminfo") as f:
        available = next(int(line.split()[1]) for line in f if line.startswith("MemAvailable:"))
    disk = os.statvfs(data)
    now = time.monotonic()
    process_cpu = host_cpu = None
    if previous:
        t, p, n, i = previous
        process_cpu = round(100 * (ticks-p) / hz / (now-t), 3)
        if total > n:
            host_cpu = round(100 * (1 - (idle-i)/(total-n)), 3)
    previous = now, ticks, total, idle
    out.writerow([int(time.time()*1000), process_cpu, host_cpu, rss, available,
                  disk.f_bavail*disk.f_frsize//1024, disk.f_blocks*disk.f_frsize//1024])
    sys.stdout.flush()
    if done:
        break
    deadline = now + int(interval)
    while time.monotonic() < deadline:
        for child in collectors:
            os.kill(child, 0)
        if select.select([3], [], [], max(0, min(1, deadline-time.monotonic())))[0]:
            done = True
            break
PY
kill -0 "$db_pid" "$io_pid"
