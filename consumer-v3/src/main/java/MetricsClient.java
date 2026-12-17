import com.google.gson.*;

import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.*;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.impl.client.*;
import org.apache.http.util.EntityUtils;

import util.ClientConfig;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

public class MetricsClient {
    public static void main(String[] args) throws Exception {
        if (args.length != 3 && args.length != 4) {
            throw new IllegalArgumentException("Usage: MetricsClient " + "host startTime endTime [raw|preaggregated]");
        }

        String mode = args.length == 4 ? args[3] : "raw";
        if (!"raw".equals(mode)
                && !"preaggregated".equals(mode)
                && !"snapshot".equals(mode)
                && !"redis".equals(mode) && !"buckets".equals(mode)) {
            throw new IllegalArgumentException("Invalid analytics mode");
        }
        Instant.parse(args[1]);
        Instant.parse(args[2]);
        URIBuilder uri = new URIBuilder("http://" + args[0] + ":" + ClientConfig.SERVER_PORT
                + ClientConfig.CONTEXT_PATH + "/metrics");
        uri.addParameter("skierID", "1").addParameter("resortID", "1")
                .addParameter("dayID", "1").addParameter("topN", "100")
                .addParameter("startTime", args[1]).addParameter("endTime", args[2]);
        uri.addParameter("analyticsMode", mode);
        RequestConfig config = RequestConfig.custom().setConnectTimeout(5000).setSocketTimeout(150000)
                .setConnectionRequestTimeout(5000).build();
        try (CloseableHttpClient client = HttpClients.custom().setDefaultRequestConfig(config).disableAutomaticRetries()
                             .disableCookieManagement()
                             .build();
             CloseableHttpResponse response = client.execute(new HttpGet(uri.build()))) {
            int status = response.getStatusLine().getStatusCode();
            String body = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);

            System.out.println("Metrics API HTTP " + status);
            if (status != 200) {
                throw new IllegalStateException("Metrics API failed: " + body);
            }
            JsonObject json = JsonParser.parseString(body).getAsJsonObject();
            requireFields(json.getAsJsonObject("coreQueries"), "skierStats",
                    "resortLeaderboard", "resortsVisited", "activeSkiers");
            requireFields(json.getAsJsonObject("analyticsQueries"), "swipesPerSecond",
                    "swipesPerMinute", "mostActiveSkiers", "mostActiveResorts", "participationPatterns");
            requireFields(json.getAsJsonObject("queryLatencyMs"), "skierStats", "resortLeaderboard",
                    "resortsVisited", "activeSkiers", "swipesPerSecond", "swipesPerMinute", "mostActiveSkiers",
                    "mostActiveResorts", "participationPatterns");
            if ("preaggregated".equals(mode) || "snapshot".equals(mode)) {
                JsonObject sources = json.getAsJsonObject("analyticsQuerySources");
                String[] fields = {"activeSkiers", "swipesPerSecond", "swipesPerMinute", "mostActiveSkiers",
                        "mostActiveResorts", "participationPatterns"};
                requireFields(sources, fields);
                String generation = null;
                for (String field : fields) {
                    JsonObject source = sources.getAsJsonObject(field);
                    if (!"materialized".equals(source.get("source").getAsString())) {
                        throw new IllegalStateException("Requested materialized test but query fell back: " + field);
                    }
                    requireFields(source, "generation");
                    String current = source.get("generation").getAsString();
                    if (generation == null) {
                        generation = current;
                    } else if (!generation.equals(current)) {
                        throw new IllegalStateException("Mixed analytics snapshot generations");
                    }
                }
            }
            if ("buckets".equals(mode)) {

                JsonObject sources =
                        json.getAsJsonObject("analyticsQuerySources");

                String[] fields = {
                        "activeSkiers",
                        "mostActiveSkiers",
                        "swipesPerSecond",
                        "swipesPerMinute",
                        "mostActiveResorts",
                        "participationPatterns"
                };

                requireFields(sources, fields);

                String generation = null;

                for (String field : fields) {

                    JsonObject source =
                            sources.getAsJsonObject(field);

                    requireFields(
                            source,
                            "source",
                            "generation"
                    );

                    if (!"redis_buckets".equals(
                            source.get("source").getAsString())) {

                        throw new IllegalStateException(
                                "Redis bucket test fell back: " + field
                        );
                    }

                    String current =
                            source.get("generation").getAsString();

                    if (generation == null) {

                        generation = current;

                    } else if (!generation.equals(current)) {

                        throw new IllegalStateException(
                                "Mixed bucket generations"
                        );
                    }
                }
            }
            System.out.println(new GsonBuilder().setPrettyPrinting().create().toJson(json));
        }
    }

    private static void requireFields(JsonObject object, String... keys) {
        if (object == null) {
            throw new IllegalStateException("Missing metrics section");
        }
        for (String key : keys) {
            if (!object.has(key) || object.get(key).isJsonNull()) {
                throw new IllegalStateException("Missing metrics field: " + key);
            }
        }
    }
}
