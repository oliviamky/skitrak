#!/usr/bin/env bash
# Sourced by run-benchmark after it has isolated the benchmark writers.
mongo_eval() {
  local uri
  uri=$(mongo_uri 127.0.0.1 "$MONGO_PORT") || return 1
  if [[ "$uri" == *\?socketTimeoutMS=* || "$uri" == *\&socketTimeoutMS=* ]]; then
    uri=$(printf '%s' "$uri" | sed -E 's/([?&]socketTimeoutMS=)[0-9]+/\1600000/') || return 1
  elif [[ "$uri" == *\?* ]]; then
    uri="${uri}&socketTimeoutMS=600000"
  else
    uri="${uri}?socketTimeoutMS=600000"
  fi

  printf '%s' "$uri" | ssh "${SSH_OPTS[@]}" "$MONGO_HOST" \
    "flock -w 30 /tmp/skitrak-mongo-maintenance.lock mongosh --quiet --nodb --eval 'const benchDb=connect(require(\"fs\").readFileSync(0,\"utf8\")); $1'"
}
count_day_one() {
  mongo_eval 'print(benchDb.swipes.countDocuments({dayID:1}))'
}
count_day_one_window() {
  local iso='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$'
  [[ $1 =~ $iso && $2 =~ $iso ]] || return 2
  mongo_eval "print(benchDb.swipes.countDocuments({dayID:1,timestamp:{\$gte:ISODate(\"$1\"),\$lt:ISODate(\"$2\")}}))"
}
# Use the same schema as manual setup; no duplicate index creation/verification.
compact_mongo_eval() {
  local schema
  schema=$(cat "$PROJECT_ROOT/database/schema.js") || return 1
  mongo_eval "$schema
$1"
}
verify_compact_db() {
  compact_mongo_eval 'verifyCompactSwipeSchema(benchDb); print("COMPACT_SCHEMA_VERIFIED");'
}
reset_benchmark_db() {
  compact_mongo_eval "$(cat <<'MONGO_JS'
    // Only day 1 benchmark rows may be removed. Legacy other-day history is never converted or deleted implicitly.
    const dayOne = {dayID:{$in:[1,"1"]}};
    const hasOtherDays = !!benchDb.swipes.findOne({dayID:{$nin:[1,"1"]}}, {_id:1});
    if (hasOtherDays && !hasCompactValidator(benchDb))
        throw new Error("Legacy non-benchmark history exists: back up and migrate separately before reset");
    if (hasOtherDays) verifyCompactSwipeSchema(benchDb);

    if (!benchDb.projection_state.replaceOne({_id:"redis-buckets"},
        {_id:"redis-buckets",ready:false},{upsert:true,writeConcern:{w:1,j:true}}).acknowledged) quit(1);
    const analytics = benchDb.analytics_windows.deleteMany({});
    const snapshots = benchDb.resort_leaderboards.deleteMany({"_id.dayID":"1"});
    if (!analytics.acknowledged || !snapshots.acknowledged) quit(1);
    let deleted;
    if (hasOtherDays) {
        const result = benchDb.swipes.deleteMany(dayOne);
        if (!result.acknowledged) quit(1);
        deleted = result.deletedCount;
    } else {
        deleted = benchDb.swipes.estimatedDocumentCount();
        if (benchDb.getCollectionNames().includes("swipes") && !benchDb.swipes.drop()) quit(1);
    }
    ensureCompactSwipeSchema(benchDb);
    if (benchDb.swipes.countDocuments(dayOne) !== 0 ||
        benchDb.resort_leaderboards.countDocuments({"_id.dayID":"1"}) !== 0 ||
        benchDb.analytics_windows.countDocuments({}) !== 0) quit(1);
    print("DB reset: deleted " + deleted + " swipes, " + snapshots.deletedCount + " leaderboards, " + analytics.deletedCount + " analytics snapshots");
MONGO_JS
)"
}
verify_benchmark_reset() {
  compact_mongo_eval "$(cat <<'MONGO_JS'
    const name = benchDb.getName();
    const busy = benchDb.getSiblingDB("admin").aggregate([
      {$currentOp:{allUsers:false,idleConnections:false}},
      {$match:{active:true}}
    ]).toArray().filter(op =>
      (op.ns || "").startsWith(name + ".") ||
      (op.command && op.command.$db === name));
    if (busy.length) throw new Error("Database operation still active");
    verifyCompactSwipeSchema(benchDb);
    if (benchDb.swipes.countDocuments({dayID:{$in:[1,"1"]}}) !== 0 ||
        benchDb.resort_leaderboards.countDocuments({"_id.dayID":"1"}) !== 0 ||
        benchDb.analytics_windows.countDocuments({}) !== 0)
      throw new Error("Reset data checks failed");
    print("RESET_VERIFIED");
MONGO_JS
)"
}
configure_benchmark_db() {
  sync_mongodb_uri "$CONSUMER_HOST" "$SERVICE"
  local ip
  for ip in "${SERVERS[@]}"; do
    sync_mongodb_uri "$SSH_USER@$ip" skitrak-tomcat.service
  done
}
