# Assignment 3 performance evidence

The formal runs all used a batch size of 1,000 and a 500 ms flush interval. Each run reported `PASS_WITH_RETRIES`, with zero terminal HTTP failures, successful final count reconciliation, and zero final ready, unacknowledged, and dead-letter messages. Count reconciliation checks aggregate totals.

| Formal run | Logical swipes including warmup | HTTP 429 attempts | Highest sustained persisted deliveries/s (at least 30 seconds) |
| --- | ---: | ---: | ---: |
| [Baseline](baseline-500k/report.txt) | 500,000 | 1,317 | 12,749.47 |
| [Stress](stress-1m/report.txt) | 1,000,000 | 7,888 | 12,705.31 |
| [Endurance](endurance-18m/report.txt) | 18,032,000 | 45,069 | 10,192.83 |

The sustained rate is the highest qualifying interval recorded in each report. For time series, runtime settings, and Metrics API logs, open the [baseline](baseline-500k/), [stress](stress-1m/), or [endurance](endurance-18m/) folder. The screenshots are saved as `metrics-client.png`, with the captured response in `metrics-buckets.log`.

## Batch tuning and controlled load

The five tuning runs are [100 / 100 ms](batch-100-flush-100ms/report.txt), [500 / 500 ms](batch-500-flush-500ms/report.txt), [1,000 / 500 ms](batch-1000-flush-500ms/report.txt), [5,000 / 500 ms](batch-5000-flush-500ms/report.txt), and [1,000 / 1,000 ms](batch-1000-flush-1000ms/report.txt).

The earlier controlled-load series used batch size 500 and a 500 ms flush. Its [comparison CSV](../supporting-evidence/performance-report/benchmark-comparison.csv) includes the five tuning runs and the 9,000 and 10,500 attempts/s caps alongside the corresponding unrestricted stress run. The [degradation curve](../supporting-evidence/performance-report/load-degradation.png) comes from that controlled-load series. The commands, logs, and historical resource figures are in the [supporting evidence archive](../supporting-evidence/).

## Resilience, backup, and query validation

- [Resilience and recovery logs](../resilience-results/) cover MongoDB recovery, write resilience, read checks, Dashboard fallback, and poison messages.
- [Backup verification](../supporting-evidence/backup-verification.log) records the archive checksum, gzip integrity, and a successful restore dry run for the archive containing 10,600,010 swipe documents. The recorded validation scope ends at the dry run. [Reset scope](../supporting-evidence/reset-scope.json).
- Query evidence includes [raw, preaggregated, and Redis comparisons](../monitoring/query-optimization-comparison/), [distributed Redis cache checks](../monitoring/distributed-redis-cache/), [time-window boundary validation](../monitoring/redis-validation/), and [before/after optimization logs](../monitoring/optimization-logs/).
- [Deployment verification](../supporting-evidence/deployment/) records the deployed ingest and consumer checks and local artifact checksums.

In the archived `client.log` and `consumer-summary.log`, `ts` values are milliseconds relative to the earliest sample across both logs for that run.
