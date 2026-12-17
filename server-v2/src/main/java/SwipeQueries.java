import com.mongodb.ReadPreference;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import util.SwipeBson;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.bson.types.Binary;

public final class SwipeQueries {
    private final MongoCollection<Document> swipes;
    private final MongoCollection<Document> leaderboardSnapshots;

    public SwipeQueries(MongoDatabase db) {
        swipes = db.getCollection("swipes").withReadPreference(ReadPreference.primary());
        leaderboardSnapshots = db.getCollection("resort_leaderboards")
                .withReadPreference(ReadPreference.primary());
    }

    public SwipeQueries(MongoCollection<Document> collection) {
        swipes = collection.withReadPreference(ReadPreference.primary());
        leaderboardSnapshots = null;
    }


    private static Document stage(String op, Object value) {
        return new Document(op, value);
    }

    private static Document window(Instant start, Instant end) {
        return new Document("timestamp", new Document("$gte", Date.from(start)).append("$lt", Date.from(end)));
    }

    private List<Document> run(Document... pipeline) {
        return swipes.aggregate(Arrays.asList(pipeline)).allowDiskUse(true).maxTime(15, TimeUnit.SECONDS).into(new ArrayList<>());
    }

    private static Document asString(String field) {
        return new Document("$toString", field);
    }

    private static Document iso(Object date) {
        return new Document("$dateToString", new Document("date", date).append("format", "%Y-%m-%dT%H:%M:%S.%LZ")
                .append("timezone", "UTC"));
    }

    public Document skierStats(String skierID) {
        List<Document> stats = run(stage("$match", new Document("skierID", SwipeBson.numericId(skierID))),
                stage("$group", new Document("_id",
                                new Document("resortID", "$resortID").append("dayID", "$dayID").append("liftID", "$liftID"))
                                .append("runs", new Document("$sum", 1)).append("vertical", new Document("$sum", "$vertical"))),
                stage("$sort", new Document("runs", -1).append("_id.liftID", 1)),
                stage("$group", new Document("_id", new Document("resortID", "$_id.resortID").append("dayID", "$_id.dayID"))
                                .append("totalRuns", new Document("$sum", "$runs"))
                                .append("totalVertical", new Document("$sum", "$vertical"))
                                .append("favoriteLift", new Document("$first", "$_id.liftID"))),

                stage("$project", new Document("_id", 0).append("resortID", asString("$_id.resortID")).append("dayID", asString("$_id.dayID"))
                                .append("totalRuns", 1).append("totalVertical", 1).append("favoriteLift", asString("$favoriteLift"))),
                stage("$sort", new Document("resortID", 1).append("dayID", 1))
        );
        return new Document("skierID", skierID).append("stats", stats);
    }

    public List<Document> leaderboard(String resortID, String dayID, int topN) {
        if (leaderboardSnapshots != null && topN > 0 && topN <= 100) {
            Document key = new Document("resortID", resortID).append("dayID", dayID);
            Document snapshot = leaderboardSnapshots.find(new Document("_id", key).append("refreshedAt",
                    new Document("$gte", new Date(System.currentTimeMillis() - 90_000)))).first();

            if (snapshot != null) {
                List<Document> rankings = snapshot.getList("leaderboard", Document.class);
                return new ArrayList<>(rankings.subList(0, Math.min(topN, rankings.size())));
            }
        }
        return run(stage("$match", new Document("resortID", SwipeBson.numericId(resortID)).append("dayID", SwipeBson.numericId(dayID))),
                stage("$group", new Document("_id", "$skierID").append("totalVertical",
                        new Document("$sum", "$vertical"))),
                stage("$addFields", new Document("_id", asString("$_id"))),
                stage("$sort", new Document("totalVertical", -1).append("_id", 1)),
                stage("$limit", topN),
                stage("$project", new Document("_id", 0).append("skierID", "$_id").append("totalVertical", 1))
        );
    }

    public List<Document> resortsVisited(String skierID) {
        return run(stage("$match", new Document("skierID", SwipeBson.numericId(skierID))),
                stage("$group", new Document("_id", "$resortID").append("lastActivity",
                        new Document("$max", "$timestamp"))),
                stage("$addFields", new Document("_id", asString("$_id"))),
                stage("$sort", new Document("lastActivity", -1).append("_id", 1)),
                stage("$project", new Document("_id", 0).append("resortID", "$_id")
                                .append("lastActivity", iso("$lastActivity")))
        );
    }

    public long activeSkiers(Instant start, Instant end) {

        List<Document> rows = run(stage("$match", window(start, end)),
                stage("$group", new Document("_id", null).append("skiers", new Document("$addToSet", "$skierID"))),
                stage("$project", new Document("_id", 0).append("count", new Document("$size", "$skiers"))));

        return rows.isEmpty() ? 0 : ((Number) rows.get(0).get("count")).longValue();
    }

    public List<Document> swipeRate(Instant start, Instant end, String unit) {

        if (!unit.equals("second") && !unit.equals("minute")) {
            throw new IllegalArgumentException("Invalid bucket unit");
        }

        return run(
                stage("$match", window(start, end)),
                stage("$group", new Document("_id", new Document("$dateTrunc", new Document("date", "$timestamp")
                        .append("unit", unit).append("timezone", "UTC"))).append("swipes", new Document("$sum", 1))),
                stage("$sort", new Document("_id", 1)),
                stage("$project", new Document("_id", 0).append("bucket", iso("$_id")).append("swipes", 1))
        );
    }

    // Boundary fragments only; no top-N truncation before merging buckets.
    List<Document> verticalTotals(Instant start, Instant end) {
        return run(stage("$match", window(start, end)),
                stage("$group", new Document("_id", "$skierID").append("totalVertical", new Document("$sum", "$vertical"))),
                stage("$addFields", new Document("_id", asString("$_id"))));
    }

    public List<Document> mostActiveSkiers(Instant start, Instant end, int topN) {

        return run(stage("$match", window(start, end)),
                stage("$group", new Document("_id", "$skierID").append("totalVertical", new Document("$sum", "$vertical"))),
                stage("$addFields", new Document("_id", asString("$_id"))),
                stage("$sort", new Document("totalVertical", -1).append("_id", 1)),
                stage("$limit", topN),
                stage("$project", new Document("_id", 0).append("skierID", "$_id").append("totalVertical", 1)));
    }

    public List<Document> mostActiveResorts(Instant start, Instant end, int topN) {
        return run(
                stage("$match", window(start, end)),
                stage("$group", new Document("_id", "$resortID").append("totalSwipes", new Document("$sum", 1))),
                stage("$addFields", new Document("_id", asString("$_id"))),
                stage("$sort", new Document("totalSwipes", -1).append("_id", 1)),
                stage("$limit", topN),
                stage("$project", new Document("_id", 0).append("resortID", "$_id").append("totalSwipes", 1))
        );
    }

    public List<Document> participationPatterns(Instant start, Instant end) {
        Document hour = new Document("$floor", new Document("$divide", Arrays.asList(
                        new Document("$subtract", Arrays.asList("$time", 1)), 60)));

        return run(stage("$match", window(start, end)),
                stage("$group", new Document("_id", new Document("resortID", "$resortID")
                                        .append("dayID", "$dayID").append("hour", hour).append("skierID", "$skierID"))
                                .append("swipes", new Document("$sum", 1))),
                stage("$group", new Document("_id", new Document("resortID", "$_id.resortID")
                        .append("dayID", "$_id.dayID").append("hour", "$_id.hour"))
                        .append("uniqueSkiers", new Document("$sum", 1))
                        .append("totalSwipes", new Document("$sum", "$swipes"))),
                stage("$project", new Document("_id", 0).append("resortID", asString("$_id.resortID")).append("dayID", asString("$_id.dayID"))
                        .append("hour", "$_id.hour").append("uniqueSkiers", 1).append("totalSwipes", 1)),
                stage("$sort", new Document("resortID", 1).append("dayID", 1).append("hour", 1))
        );
    }

    // Exact identities and counts for partial UTC-minute boundaries.
    List<Document> participationEdgeRows(
            Instant start,
            Instant end) {

        Document hour = new Document(
                "$floor",
                new Document(
                        "$divide",
                        Arrays.asList(
                                new Document(
                                        "$subtract",
                                        Arrays.asList("$time", 1)
                                ),
                                60
                        )
                )
        );

        return run(
                stage("$match", window(start, end)),

                stage("$group",
                        new Document("_id",
                                new Document("resortID", "$resortID")
                                        .append("dayID", "$dayID")
                                        .append("hour", hour)
                                        .append("skierID", "$skierID")
                        ).append(
                                "swipes",
                                new Document("$sum", 1)
                        )
                ),

                stage("$project",
                        new Document("_id", 0)
                                .append("resortID", asString("$_id.resortID"))
                                .append("dayID", asString("$_id.dayID"))
                                .append("hour", "$_id.hour")
                                .append("skierID", asString("$_id.skierID"))
                                .append("swipes", 1)
                )
        );
    }

    public boolean containsEvents(String skierID, Set<String> ids) {
        if (ids.isEmpty()) {
            return true;
        }
        long count = 0;
        List<Binary> binaryIds = ids.stream().map(SwipeBson::eventId).collect(Collectors.toList());
        for (Document ignored : swipes.find(new Document("_id", new Document("$in", binaryIds))
                        .append("skierID", SwipeBson.numericId(skierID))).projection(new Document("_id", 1))
                .maxTime(500, TimeUnit.MILLISECONDS)) {
            count++;
        }

        return count == ids.size();
    }

}
