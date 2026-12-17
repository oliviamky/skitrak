import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

final class QueuePressureMonitor implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(QueuePressureMonitor.class.getName());
    private static final String PREFIX = "rabbitmq_detailed_queue_";
    private static final Pattern LINE = Pattern.compile("^([a-zA-Z0-9_:]+)\\{(.*)\\}\\s+(\\S+)(?:\\s+\\d+)?$");
    private static final Pattern LABEL = Pattern.compile("(?:^|,)\\s*([a-zA-Z_][a-zA-Z0-9_]*)=\"((?:[^\"\\\\]|\\\\.)*)\"\\s*(?=,|$)");
    private static final Pattern RESORT = Pattern.compile("resort\\.(10|[1-9])");
    private static final String[] GAUGES = {"messages_ready", "messages_unacked", "consumers"};
    private static final String ACK = "messages_acked_total";
    private static final String PUBLISH = "exchange_messages_published_total";
    private final QueueAdmission admission;
    private final ScheduledExecutorService executor;
    private final HttpClient http;
    private final HttpRequest request;
    private final String vhost;
    private final Deque<Reading> history = new ArrayDeque<>();
    private final int pollSeconds;
    private final AtomicBoolean closed = new AtomicBoolean();

    static QueuePressureMonitor startFromEnv() {
        if (!Boolean.parseBoolean(System.getenv().getOrDefault("OVERLOAD_ENABLED", "false"))) return null;
        String url = System.getenv("OVERLOAD_METRICS_URL");
        if (url == null || url.isBlank()) throw new IllegalArgumentException("OVERLOAD_METRICS_URL required");
        int max = Integer.parseInt(System.getenv().getOrDefault("OVERLOAD_GLOBAL_RPS", "10727"));
        int nodes = Integer.parseInt(System.getenv().getOrDefault("OVERLOAD_INGEST_COUNT", "4"));
        int seconds = Integer.parseInt(System.getenv().getOrDefault("OVERLOAD_POLL_SECONDS", "2"));
        return new QueuePressureMonitor(URI.create(url), System.getenv().getOrDefault("OVERLOAD_VHOST", "/"), max, nodes, seconds);
    }
    QueuePressureMonitor(URI uri, String vhost, int max, int nodes, int seconds) {
        this.vhost = vhost; this.pollSeconds = seconds;
        admission = new QueueAdmission(max, nodes, seconds, System::nanoTime);
        http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(3)).GET().build();
        executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "queue-pressure-monitor"); t.setDaemon(true); return t;
        });
        executor.scheduleWithFixedDelay(this::poll, 0, seconds, TimeUnit.SECONDS);
    }
    int admit(int resortId) { return closed.get() ? 503 : admission.admit(resortId); }
    private void poll() {
        try {
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) throw new IOException("metrics HTTP " + response.statusCode());
            Reading current = parse(response.body(), vhost, System.nanoTime());
            Reading previous = history.peekLast();
            if (previous != null && reset(previous, current)) {
                history.clear(); admission.failed();
                LOG.warning("OVERLOAD counter reset; waiting for new rate sample");
            }
            history.addLast(current);
            // Use a multi-second rate window; broker stats can arrive in batches.
            long window = Math.max(6, 2L * pollSeconds) * QueueAdmission.SECOND;
            while (history.size() > 2 && current.ns - history.toArray(new Reading[0])[1].ns >= window)
                history.removeFirst();
            Reading first = history.peekFirst();
            if (first == current) return; // fail closed until a rate interval exists
            double elapsed = (current.ns - first.ns) / 1e9;
            if (elapsed <= 0) throw new IOException("non-positive rate interval");
            QueueAdmission.Sample[] samples = new QueueAdmission.Sample[QueueAdmission.RESORTS];
            for (int i = 0; i < samples.length; i++) {
                long[] v = current.values[i], old = first.values[i];
                samples[i] = new QueueAdmission.Sample(v[0], v[1], v[2], (v[3]-old[3])/elapsed, (v[4]-old[4])/elapsed);
            }
            if (!closed.get()) LOG.info(admission.update(samples));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); admission.failed(); history.clear();
        } catch (IOException | RuntimeException e) {
            admission.failed(); history.clear();
            LOG.warning("OVERLOAD telemetry unavailable: " + e.getClass().getSimpleName());
        }
    }
    static final class Reading {
        final long ns; final long[][] values;
        Reading(long ns, long[][] values) { this.ns = ns; this.values = values; }
    }
    static boolean reset(Reading a, Reading b) {
        for (int i = 0; i < QueueAdmission.RESORTS; i++)
            if (a.values[i][3] > b.values[i][3] || a.values[i][4] > b.values[i][4]) return true;
        return false;
    }
    static Reading parse(String body, String vhost, long ns) throws IOException {
        long[][] values = new long[QueueAdmission.RESORTS][5];
        boolean[][] seen = new boolean[QueueAdmission.RESORTS][4];
        for (String line : body.split("\\R")) {
            if (!line.startsWith(PREFIX)) continue;
            Matcher m = LINE.matcher(line);
            if (!m.matches()) continue;
            String name = m.group(1).substring(PREFIX.length());
            int metric = -1;
            for (int j = 0; j < GAUGES.length; j++) if (GAUGES[j].equals(name)) metric = j;
            if (ACK.equals(name)) metric = 3;
            if (PUBLISH.equals(name)) metric = 4;
            if (metric < 0) continue;
            Map<String,String> labels = new HashMap<>();
            Matcher lm = LABEL.matcher(m.group(2));
            while (lm.find()) labels.put(lm.group(1), lm.group(2));
            if (!vhost.equals(labels.get("vhost"))) continue;
            Matcher rm = RESORT.matcher(labels.getOrDefault("queue", ""));
            if (!rm.matches()) continue;
            int i = Integer.parseInt(rm.group(1))-1;
            long value;
            try { value = new BigDecimal(m.group(3)).longValueExact(); }
            catch (NumberFormatException | ArithmeticException e) { throw new IOException("Invalid queue metric", e); }
            if (value < 0) throw new IOException("Negative queue metric");
            if (metric < 4) {
                if (seen[i][metric]) throw new IOException("Duplicate queue metric");
                seen[i][metric] = true; values[i][metric] = value;
            } else {
                // queue_exchange_metrics is per queue/exchange: sum all inbound exchanges.
                values[i][metric] = Math.addExact(values[i][metric], value);
            }
        }
        for (int i = 0; i < QueueAdmission.RESORTS; i++)
            for (int j = 0; j < 3; j++)
                if (!seen[i][j]) throw new IOException("Missing required metric for resort." + (i+1));
        // ACK/publish counters may not exist before the first activity; treat as 0.
        return new Reading(ns, values);
    }
    @Override public void close() { closed.set(true); executor.shutdownNow(); admission.failed(); }
}
