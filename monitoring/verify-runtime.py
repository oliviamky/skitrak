"""Run on the service host. Never dump the complete environment or connection string."""
import hashlib
import subprocess
import sys
from urllib.parse import parse_qs, urlsplit

unit, artifact = sys.argv[1:]


def prop(name):
    return subprocess.check_output(["systemctl", "show", unit, "-p", name, "--value"]).decode().strip()


invocation = prop("InvocationID")
pid = int(prop("MainPID"))
with open("/proc/%d/environ" % pid, "rb") as stream:
    env = dict(item.split("=", 1) for item in stream.read().decode().split("\0") if "=" in item)
print("InvocationID=" + invocation)
print("DropInPaths=" + prop("DropInPaths"))
for key in ("CONSUMER_THREADS PREFETCH_COUNT DYNAMIC_SCALING BATCH_ACK_SIZE DB_BATCH_SIZE "
            "DB_FLUSH_MS DB_WRITER_THREADS EXPECTED_SWIPES REDIS_BUCKETS_ENABLED OVERLOAD_ENABLED "
            "OVERLOAD_GLOBAL_RPS OVERLOAD_POLL_SECONDS OVERLOAD_INGEST_COUNT OVERLOAD_METRICS_URL "
            "CHANNEL_POOL_SIZE POST_RATE_LIMIT SNAPSHOT_ENABLED REDIS_ENABLED REDIS_PROJECTION_THREADS RABBITMQ_HOSTS").split():
    if key in env:
        print(key + "=" + env[key])
pool = parse_qs(urlsplit(env["MONGODB_URI"]).query)["maxPoolSize"]
if len(pool) != 1 or not pool[0].isdigit():
    sys.exit("Invalid MongoDB pool size")
print("MONGO_MAX_POOL_SIZE=" + pool[0])
digest = hashlib.sha256()
with open(artifact, "rb") as stream:
    for chunk in iter(lambda: stream.read(1048576), b""):
        digest.update(chunk)
print("SHA256=" + digest.hexdigest() + " " + artifact)
if invocation != prop("InvocationID") or pid != int(prop("MainPID")):
    sys.exit("Service changed during verification")
