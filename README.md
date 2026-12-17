# Distributed System Project : Skitrak 
## Persistence, Stats, and Analytics

## 1. Architecture and repository

```text
Load generator (HTTP POST + WebSocket subscriptions)
    -> AWS ALB -> 4 Tomcat ingest servers (server-v2)
    -> RabbitMQ topic exchange -> 10 resort queues
    -> Consumer (consumer-v3) -> bounded write-behind batches -> MongoDB
                              -> Redis analytics projection (when enabled)
                              -> RabbitMQ leaderboard fanout -> ingest WebSockets

Read clients -> Tomcat Stats / Metrics / Dashboard APIs -> MongoDB / Redis
```

| Directory | Contents |
| --- | --- |
| `server-v2/` | Ingest WAR, Stats/Metrics/Dashboard APIs, WebSocket backplane |
| `consumer-v3/` | Consumer, MongoDB batch writer, Redis projection, load generator and Metrics client |
| `database/schema.js` | Compact swipe schema, indexes and supporting collections |
| `load-tests/deployment/` | Cluster settings, deployment, benchmark and query scripts |
| `load-tests/benchmark-results/` | Formal baseline, stress, endurance and batch-tuning results |
| `load-tests/resilience-results/` | Recovery, fallback and poison-message evidence |
| `load-tests/monitoring/` | Historical query/cache optimization and correctness evidence |
| `monitoring/` | Database/host collectors, summarizer, runtime verification, screenshot generator |
| `load-tests/supporting-evidence/` | Historical deployment, controlled-load and backup evidence |
| `AI_USAGE.md` | AI usage reflection |

### Original AWS deployment

| Role | Instance | Type |
| --- | --- | --- |
| Ingest | EC1 | t2.micro |
| Ingest | EC3, EC8, EC9 | t3.micro each |
| Consumer | EC2 | t3.large |
| RabbitMQ | EC4 | c7a.large |
| MongoDB | EC5 | t3.large |
| Redis | EC6 | t3.large |
| Remote load generator | EC7 | t3.medium |

## Performance Benchmark Results

### Benchmark Configuration

| Parameter | Configuration |
|---|---:|
| Ingest Servers | 4 |
| Client Threads | 256 |
| Consumer Threads | 10 |
| RabbitMQ Resort Queues | 10 |
| RabbitMQ Prefetch Count | 1,000 |
| Publisher Channel Pool | 128 |
| Batch ACK Size | 50 |
| Database Batch Size | 1,000 |
| Database Flush Interval | 500 ms |
| Database Writer Threads | 4 |
| MongoDB Connection Pool | 20 |
| Redis Analytics | Enabled |
| Overload Protection | Enabled |

### Throughput and Latency

| Metric | Baseline (500K) | Stress (1M) | Endurance (18M) |
|---|---:|---:|---:|
| Total Logical Events | 500,000 | 1,000,000 | 18,032,000 |
| HTTP Ingestion Throughput (req/s) | 12,706.34 | 11,711.33 | 9,120.75 |
| Database Write Throughput (events/s) | 10,950.96 | 10,818.72 | 9,092.45 |
| Mean HTTP Latency (ms) | 14.07 | 10.25 | 6.19 |
| Median HTTP Latency (ms) | 10 | 6 | 4 |
| P95 HTTP Latency (ms) | 34 | 29 | 17 |
| P99 HTTP Latency (ms) | 85 | 62 | 35 |
| Mean Consumer Lag (ms) | 1,170.53 | 1,051.35 | 841.60 |
| Mean DB Batch Write Latency (ms) | 228.93 | 290.20 | 355.39 |
| P95 DB Batch Write Latency (ms) | 402.65 | 465.57 | 553.65 |
| P99 DB Batch Write Latency (ms) | 457.18 | 545.26 | 671.09 |
| Mean WebSocket Push Latency (ms) | 1,453.04 | 1,113.99 | 119.69 |
| P95 WebSocket Push Latency (ms) | 3,022 | 3,485 | 881 |

HTTP throughput and latency are measured during the main ingestion phase. 

Database write throughput is measured independently by the consumer-side persistence pipeline.

The baseline and stress tests use unpaced traffic, while the endurance test applies a configured HTTP attempt-rate cap of 10,000 requests per second.

### Reliability and Event Count Reconciliation

| Metric | Baseline (500K) | Stress (1M) | Endurance (18M) |
|---|---:|---:|---:|
| Successful HTTP 201 Responses | 500,000 | 1,000,000 | 18,032,000 |
| Publisher Confirmed Events | 500,000 | 1,000,000 | 18,032,000 |
| Consumer Received Deliveries | 500,000 | 1,000,000 | 18,032,000 |
| Consumer Acknowledged Deliveries | 500,000 | 1,000,000 | 18,032,000 |
| MongoDB Persisted Documents | 500,000 | 1,000,000 | 18,032,000 |
| HTTP 429 Attempts | 1,317 | 7,888 | 45,069 |
| HTTP 503 Attempts | 0 | 0 | 0 |
| Final Failed Logical Requests | 0 | 0 | 0 |
| Aggregation Failures | 0 | 0 | 0 |
| ACK Send Failures | 0 | 0 | 0 |
| Final Ready Messages | 0 | 0 | 0 |
| Final Unacknowledged Messages | 0 | 0 | 0 |
| Final Dead-Letter Queue Depth | 0 | 0 | 0 |
| Benchmark Result | PASS_WITH_RETRIES | PASS_WITH_RETRIES | PASS_WITH_RETRIES |

### Queue Behavior and Batch Processing

| Metric | Baseline (500K) | Stress (1M) | Endurance (18M) |
|---|---:|---:|---:|
| Peak Ready Queue Depth | 34,181 | 36,649 | 55,329 |
| Peak Ready + Unacknowledged Messages | 44,181 | 46,649 | 65,329 |
| Database Write Batches | 501 | 1,001 | 18,071 |
| Mean Database Batch Size | 998.00 | 999.00 | 997.84 |
| Maximum Database Batch Size | 1,000 | 1,000 | 1,000 |
| Consumer ACK Calls | 12,471 | 24,190 | 427,705 |

### Endurance Test Highlights

- Processed and persisted 18.032 million ski lift swipe events.
- Achieved an HTTP ingestion throughput of 9,120.75 requests/sec.
- Achieved a database write throughput of 9,092.45 events/sec.
- Reached a maximum sustained database persistence rate of 10,192.83 events/sec over a continuous interval exceeding 30 seconds.
- Maintained P95 HTTP latency of 17 ms and P99 HTTP latency of 35 ms.
- Completed with zero final failed logical requests and zero remaining RabbitMQ messages.
- Successfully reconciled final event counts across the ingestion, messaging, consumption, and persistence layers.

## 2. Build

Run from the repository root using JDK 11+ and Maven:

```bash
mvn -f server-v2/pom.xml clean package -DskipTests
mvn -f consumer-v3/pom.xml clean package -DskipTests
```

Artifacts:

```text
server-v2/target/server-v2-1.0-SNAPSHOT.war
consumer-v3/target/ski-consumer-1.0-SNAPSHOT.jar
```

Use Tomcat 9 (the application uses `javax.servlet` and `javax.websocket`). Deploy the WAR as `ski-servlet.war` so the context path is `/ski-servlet`. The shaded consumer JAR runs `ConsumerPool`; `IngestPath` and `MetricsClient` are separate client entry points in the same Maven module.

## 3. Configure and deploy to AWS

### 3.1 Prerequisites

- Provision the nine hosts and ALB in the role layout above, with SSH access
- Controller: Bash, Git, JDK 11+, Maven, Python 3, SSH/SCP, curl, unzip, and `sntp` (macOS clock check). EC7: Java, Maven, Bash, systemd and standard Linux tools. Synchronize all host clocks.
- EC5: MongoDB, `mongosh`, `mongodump`/`mongorestore` for backup, Python 3, util-linux (`lsblk`, `findmnt`), GNU `stdbuf`, sysstat (`iostat`), and sufficient disk space. EC4: RabbitMQ, `rabbitmqctl`, Python 3, and Prometheus plugin. EC6: compatible Redis 6 tools/service prerequisites for `deploy-redis.sh`.
- EC1/3/8/9: Tomcat 9 at `/opt/tomcat9`, managed by `skitrak-tomcat.service`. EC2: `skitrak-consumer.service` launching `/home/ec2-user/skitrak/ski-consumer-1.0-SNAPSHOT.jar`. All Java services must have an appropriate `-Drabbitmq.host` setting and RabbitMQ credentials in their protected environment. Each ingest service must use its distinct `-Dserver.id`. Configure MongoDB and Redis private network access only. Ensure the controller can reach each ingest health endpoint directly, because the harness checks individual hosts.
- Configure both application service types to load `/etc/skitrak-mongodb.env` via `EnvironmentFile=`. 
- ALB: register all four ingest targets, HTTP port 8080, health check `/ski-servlet/health`; wait for all targets to be healthy. uses a 30 s health-check interval, 5 s timeout, thresholds 2 healthy / 3 unhealthy, sticky sessions and idle timeout greater than 60 s. Verify your actual ALB settings rather than assuming the historical values persisted.

### 3.2 Cluster configuration

```bash
# Create the local-only file and edit it before using any deployment scripts.
touch load-tests/deployment/cluster.local.env
chmod 600 load-tests/deployment/cluster.local.env
```

Example contents of that file (not a command to run with placeholders):

```bash
SSH_KEY='/absolute/path/to/your-key.pem'
SSH_USER='ec2-user'
EC1_IP='REPLACE_EC1_PUBLIC_IP'
EC2_IP='REPLACE_EC2_PUBLIC_IP'
EC3_IP='REPLACE_EC3_PUBLIC_IP'
EC4_IP='REPLACE_EC4_PUBLIC_IP'
EC5_IP='REPLACE_EC5_PUBLIC_IP'
EC6_IP='REPLACE_EC6_PUBLIC_IP'
EC7_IP='REPLACE_EC7_PUBLIC_IP'
EC8_IP='REPLACE_EC8_PUBLIC_IP'
EC9_IP='REPLACE_EC9_PUBLIC_IP'
ALB_HOST='REPLACE_ALB_DNS_NAME'
MONGO_PRIVATE_IP='REPLACE_EC5_PRIVATE_IP'
MONGO_PORT=27017
MONGO_DATABASE=skitrak
MONGO_AUTH_ENABLED=true
MONGO_USERNAME='REPLACE_URI_ENCODED_USERNAME'
MONGO_PASSWORD='REPLACE_URI_ENCODED_PASSWORD'
MONGO_AUTH_SOURCE=skitrak
REDIS_PRIVATE_IP='REPLACE_EC6_PRIVATE_IP'
REDIS_ENABLED=true
REDIS_PORT=6379
REDIS_MAXMEMORY_MB=4096
RABBIT_METRICS_HOST='REPLACE_EC4_PRIVATE_IP'
```

For a read-only check, source `cluster.env` and verify SSH access:

```bash
source load-tests/deployment/cluster.env
ssh -i "$SSH_KEY" -o BatchMode=yes "$CONSUMER_HOST" 'hostname; java -version'
ssh -i "$SSH_KEY" -o BatchMode=yes "$MONGO_HOST" 'systemctl is-active mongod'
ssh -i "$SSH_KEY" -o BatchMode=yes "$RABBIT_HOST" 'sudo -n rabbitmqctl status'
```

### 3.3 Initialize MongoDB

```bash
scp -i "$SSH_KEY" database/schema.js "$MONGO_HOST:/tmp/skitrak-schema.js"
ssh -i "$SSH_KEY" "$MONGO_HOST"
# On EC5: enter an authorized account and its password at the prompts.
mongosh --host 127.0.0.1 --port 27017 --authenticationDatabase skitrak \
  --username skitrak --file /tmp/skitrak-schema.js --password
```

```bash
bash load-tests/deployment/setup-mongodb-monitor.sh --create
```

### 3.4 Initialize the application and broker

```bash
bash load-tests/deployment/deploy-ec1-ec3.sh
for ip in "${SERVERS[@]}"; do
  curl -fsS "http://$ip:8080/ski-servlet/health"
done
scp -i "$SSH_KEY" load-tests/deployment/setup-rabbitmq.sh "$RABBIT_HOST:/tmp/skitrak-setup-rabbitmq.sh"
ssh -i "$SSH_KEY" "$RABBIT_HOST" 'bash /tmp/skitrak-setup-rabbitmq.sh'
```

Redi deployment and configuration

```bash
REDIS_ENABLED=true bash load-tests/deployment/deploy-redis.sh
bash load-tests/deployment/deploy-ec2.sh
```

```bash
curl -fsS "http://$ALB_HOST/ski-servlet/health"
ssh -i "$SSH_KEY" "$CONSUMER_HOST" 'systemctl is-active skitrak-consumer.service'
ssh -i "$SSH_KEY" "$RABBIT_HOST" \
  'sudo -n rabbitmqctl -q list_queues name messages_ready messages_unacknowledged'
```

## 4. Load tests and historical configurations

**Reset warning:** `RESET_DB=true` resets day-1 benchmark swipe data, day-1 leaderboard snapshots, analytics windows and projection readiness (and can recreate the swipe collection when appropriate). 
### 4.1 Shared settings

```bash
source load-tests/deployment/cluster.env
export CLIENT_THREADS=256 CONSUMER_THREADS=10 PREFETCH_COUNT=1000
export CHANNEL_POOL_SIZE=128 BATCH_ACK_SIZE=50 DB_WRITER_THREADS=4
export DYNAMIC_SCALING=false CLIENT_LOCATION=remote SAMPLE_SEC=5
export OVERLOAD_ENABLED=true OVERLOAD_GLOBAL_RPS=20000 OVERLOAD_POLL_SECONDS=2
export POST_RATE_LIMIT=0 REDIS_ENABLED=true DEPLOY_REDIS=false RUN_SNAPSHOT=false
export TARGET_HOST="$ALB_HOST" TARGET_PORT=80
```

Keep `REDIS_ENABLED=true` in the local configuration for these runs. `DEPLOY_REDIS=false` assumes Redis and its credentials are already deployed; 
### 4.2 Short smoke test on the provisioned cluster

```bash
RESET_DB=false TOTAL_SWIPES=50000 TARGET_RPS=1000 \
DB_BATCH_SIZE=1000 DB_FLUSH_MS=500 MONGO_MAX_POOL_SIZE=20 \
bash load-tests/deployment/run-benchmark.sh
```

### 4.3 Formal tests (one at a time, authorized reset only)

| Case | Total swipes | Attempt cap/s | Batch | Flush | Mongo pool |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 500,000 | Unpaced | 1000 | 500 ms | 20 |
| Stress | 1,000,000 | Unpaced | 1000 | 500 ms | 20 |
| Endurance | 18,032,000 | 10,000 | 1000 | 500 ms | 20 |

```bash
# Baseline — 500K
RESET_DB=true TOTAL_SWIPES=500000 TARGET_RPS=0 \
DB_BATCH_SIZE=1000 DB_FLUSH_MS=500 MONGO_MAX_POOL_SIZE=20 \
bash load-tests/deployment/run-benchmark.sh

# Stress — 1M
RESET_DB=true TOTAL_SWIPES=1000000 TARGET_RPS=0 \
DB_BATCH_SIZE=1000 DB_FLUSH_MS=500 MONGO_MAX_POOL_SIZE=20 \
bash load-tests/deployment/run-benchmark.sh

# Endurance — 18M main swipes plus 32K warmup
RESET_DB=true TOTAL_SWIPES=18032000 TARGET_RPS=10000 \
DB_BATCH_SIZE=1000 DB_FLUSH_MS=500 MONGO_MAX_POOL_SIZE=20 \
bash load-tests/deployment/run-benchmark.sh
```

### 4.4 Batch/flush tuning (five cases)

Use the shared settings above and run only the desired case. All five historically used 500K swipes, no attempt cap and MongoDB pool size 10.

```bash
# Each command resets the isolated benchmark dataset.
RESET_DB=true TOTAL_SWIPES=500000 TARGET_RPS=0 MONGO_MAX_POOL_SIZE=10 DB_BATCH_SIZE=100 DB_FLUSH_MS=100 bash load-tests/deployment/run-benchmark.sh
RESET_DB=true TOTAL_SWIPES=500000 TARGET_RPS=0 MONGO_MAX_POOL_SIZE=10 DB_BATCH_SIZE=500 DB_FLUSH_MS=500 bash load-tests/deployment/run-benchmark.sh
RESET_DB=true TOTAL_SWIPES=500000 TARGET_RPS=0 MONGO_MAX_POOL_SIZE=10 DB_BATCH_SIZE=1000 DB_FLUSH_MS=500 bash load-tests/deployment/run-benchmark.sh
RESET_DB=true TOTAL_SWIPES=500000 TARGET_RPS=0 MONGO_MAX_POOL_SIZE=10 DB_BATCH_SIZE=5000 DB_FLUSH_MS=500 bash load-tests/deployment/run-benchmark.sh
RESET_DB=true TOTAL_SWIPES=500000 TARGET_RPS=0 MONGO_MAX_POOL_SIZE=10 DB_BATCH_SIZE=1000 DB_FLUSH_MS=1000 bash load-tests/deployment/run-benchmark.sh
```

The write-behind batch size and flush interval are separate from RabbitMQ `PREFETCH_COUNT` and `BATCH_ACK_SIZE`. 
### 4.5 Controlled load and degradation

```bash
RESET_DB=true TOTAL_SWIPES=500000 TARGET_RPS=9000 MONGO_MAX_POOL_SIZE=10 DB_BATCH_SIZE=500 DB_FLUSH_MS=500 bash load-tests/deployment/run-benchmark.sh
RESET_DB=true TOTAL_SWIPES=500000 TARGET_RPS=10500 MONGO_MAX_POOL_SIZE=10 DB_BATCH_SIZE=500 DB_FLUSH_MS=500 bash load-tests/deployment/run-benchmark.sh
RESET_DB=true TOTAL_SWIPES=1000000 TARGET_RPS=0 MONGO_MAX_POOL_SIZE=10 DB_BATCH_SIZE=500 DB_FLUSH_MS=500 bash load-tests/deployment/run-benchmark.sh
```

## 5. Run the load generator independently

```bash
HOST="$ALB_HOST"
TARGET_PORT=80 TOTAL_SWIPES=50000 TARGET_RPS=1000 \
mvn -f consumer-v3/pom.xml compile exec:java \
  -Dexec.mainClass=IngestPath "-Dexec.args=$HOST 64"
```

## 6. API verification

```bash
BASE=http://localhost:8080/ski-servlet
# On AWS instead: BASE="http://$ALB_HOST/ski-servlet"
curl -i "$BASE/health"
EVENT_ID=$(uuidgen | tr '[:upper:]' '[:lower:]')
POST_URL="$BASE/skiers/1/seasons/2026/days/1/skiers/12345"
curl -i -X POST "$POST_URL" \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $EVENT_ID" \
  -d '{"time":217,"liftID":3}'
curl -i "$BASE/skiers/12345/stats?afterEventId=$EVENT_ID"
```

Expected: health HTTP 200; valid POST HTTP 201; 

WebSocket URL: `ws://localhost:8080/ski-servlet/leaderboard/1` (or `ws://ALB_DNS/ski-servlet/leaderboard/1`). Connect with a WebSocket client such as `wscat` if installed:

```bash
wscat -c ws://localhost:8080/ski-servlet/leaderboard/1
```

### Metrics API

```bash
# Set these to the actual run interval; examples must not be reused for new runs.
START_UTC='T+0ms'
END_UTC='T+2097000ms'
curl -fsSG "$BASE/metrics" \
  --data-urlencode 'skierID=1' --data-urlencode 'resortID=1' \
  --data-urlencode 'dayID=1' --data-urlencode 'topN=100' \
  --data-urlencode "startTime=$START_UTC" --data-urlencode "endTime=$END_UTC" \
  --data-urlencode 'analyticsMode=raw'
```

```bash
# HOST is the ALB hostname or direct server IP, without a URL scheme.
HOST="$ALB_HOST"
TARGET_PORT=80 mvn -f consumer-v3/pom.xml compile exec:java \
  -Dexec.mainClass=MetricsClient "-Dexec.args=$HOST $START_UTC $END_UTC buckets"

# Standalone optimized query benchmark (logs and status saved automatically).
TARGET_HOST="$ALB_HOST" TARGET_PORT=80 REDIS_ENABLED=true RUN_SNAPSHOT=false \
bash load-tests/deployment/run-query-benchmark.sh "$START_UTC" "$END_UTC"
```

## 7. Resilience, backup and recovery

```bash
bash load-tests/deployment/configure-resilience.sh show test
# Only on an authorized test cluster:
# bash load-tests/deployment/configure-resilience.sh apply test
# Restart affected services only after queues drain.
```

```bash
ssh -i "$SSH_KEY" "$CONSUMER_HOST" 'sudo -n journalctl -u skitrak-consumer.service -n 100 --no-pager'
ssh -i "$SSH_KEY" "$RABBIT_HOST" 'sudo -n rabbitmqctl -q list_queues name messages_ready messages_unacknowledged'
```

### Backup evidence and safe verification

```bash
umask 077
BACKUP_DIR=$(mktemp -d "$HOME/skitrak-backup.XXXXXX")
mongodump --host 127.0.0.1 --port 27017 --authenticationDatabase skitrak \
  --username skitrak --db skitrak --archive="$BACKUP_DIR/skitrak.archive.gz" --gzip --password
sha256sum "$BACKUP_DIR/skitrak.archive.gz"
gzip -t "$BACKUP_DIR/skitrak.archive.gz"
mongorestore --host 127.0.0.1 --port 27017 --authenticationDatabase skitrak \
  --username skitrak --archive="$BACKUP_DIR/skitrak.archive.gz" --gzip --dryRun --password
```

## 8. Monitoring and evidence

| File | Interpretation |
| --- | --- |
| `config.txt`, `runtime-consumer.txt`, `git-sha.txt`, `git-status.txt` | Requested/effective settings and version provenance |
| `client.log`, `report.txt`, `throughput_10s.csv` | Load results, retries, latency and counts |
| `queue-depth.csv`, `queue-policies.json`, `producer-snapshots.txt` | Queue behavior and publisher evidence |
| `db-writes.csv`, `consumer-pool.csv`, `consumer-summary.log` | Persisted delivery rates, driver pool and consumer metrics |
| `database-metrics.csv`, `monitoring-summary.json` | Aggregated database and resource metrics |
| `mongodb-status.jsonl`, `mongodb-intervals.csv`, `mongodb-locks.csv` | Raw server counters, interval rates and lock waits |
| `mongodb-resources.csv`, `mongodb-disk-io.csv`, `mongodb-filesystem.json`, `mongodb-device-chain.log`, `mongodb-lsblk.log` | Resource trends and actual backing disk identification |
| `metrics-buckets.log`, `metrics-client.png`, `query-status.txt` | Post-load query response, rendered client-log evidence and query-stage status |

To try the summarizer offline, copy the archived endurance run to a scratch directory before running it:

```bash
SCRATCH=$(mktemp -d)
cp -R load-tests/benchmark-results/endurance-18m "$SCRATCH/"
python3 monitoring/summarize-benchmark.py "$SCRATCH/endurance-18m"
```

## 9. Common startup failures

| Symptom | Check |
| --- | --- |
| SSH or missing host errors | `cluster.local.env`, private key permissions, `ec2-user`, host routing and noninteractive sudo |
| WAR returns 404 | Deployment name `ski-servlet.war`, Tomcat 9, service logs, correct context path |
| Consumer fails to register | RabbitMQ topology, credentials, compact schema, MongoDB URI, `skitrak-consumer.service` |
| Redis readiness fails | Redis service and private routing, protected credentials, projection flags and consumer rebuild completion |
| Monitoring preflight fails | Dedicated `clusterMonitor` URI, `mongosh`, Python, `findmnt`, `lsblk`, `iostat`, disk space |
| Queue not clean / queue guard triggers | Stop external producers; inspect ready, unacked, DLQ and effective queue limits. Do not purge queues to bypass validation |
| Query 503 or token not visible | Check MongoDB availability, drain and persistence; retry the same consistency token |
| Benchmark starts but query stage fails | Inspect `query-status.txt`, query logs, `benchmark-errors.log`, Redis readiness and the query UTC window |
