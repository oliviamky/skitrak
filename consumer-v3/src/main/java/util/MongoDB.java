package util;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.management.JMXConnectionPoolListener;
import com.mongodb.event.ConnectionPoolListener;
import com.mongodb.event.ConnectionCheckOutFailedEvent;
import com.mongodb.event.ConnectionCheckedOutEvent;
import com.mongodb.event.ConnectionCheckedInEvent;
import java.util.concurrent.TimeUnit;
import org.bson.Document;

import javax.management.JMException;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import java.lang.management.ManagementFactory;
import java.util.logging.Logger;

public class MongoDB implements AutoCloseable {

    private final MongoClient client;
    private final MongoDatabase database;
    private final CheckoutMetrics checkouts = new CheckoutMetrics();

    static final class CheckoutMetrics implements ConnectionPoolListener {
        private final TimeMetric wait = new TimeMetric();
        private final TimeMetric failedWait = new TimeMetric();
        private long checkedOut, peak, failures, timeouts;

        @Override
        public synchronized void connectionCheckedOut(ConnectionCheckedOutEvent event) {
            wait.recordDuration(event.getElapsedTime(TimeUnit.NANOSECONDS));
            peak = Math.max(peak, ++checkedOut);
        }

        @Override
        public synchronized void connectionCheckedIn(ConnectionCheckedInEvent event) {
            checkedOut--;
        }

        @Override
        public synchronized void connectionCheckOutFailed(ConnectionCheckOutFailedEvent event) {
            failedWait.recordDuration(event.getElapsedTime(TimeUnit.NANOSECONDS));
            failures++;
            if (event.getReason() == ConnectionCheckOutFailedEvent.Reason.TIMEOUT) timeouts++;
        }

        synchronized String summary() {
            return "DB_POOL_CHECKOUT ts=" + System.currentTimeMillis() + " checkedOut=" + checkedOut
                    + " peakCheckedOut=" + peak + " failures=" + failures + " timeouts=" + timeouts
                    + " " + wait.summary("DB_CHECKOUT_WAIT") + " " + failedWait.summary("DB_FAILED_CHECKOUT_WAIT");
        }
    }

    public MongoDB() {
        String uri = System.getenv("MONGODB_URI");
        if (uri == null || uri.isBlank()) {
            throw new IllegalStateException(
                    "MONGODB_URI is not configured");
        }
        client = MongoClients.create(
                MongoClientSettings.builder().applyConnectionString(new ConnectionString(uri))
                        .uuidRepresentation(org.bson.UuidRepresentation.UNSPECIFIED)
                        .applyToConnectionPoolSettings(b ->
                                b.addConnectionPoolListener(new JMXConnectionPoolListener())
                                        .addConnectionPoolListener(checkouts)).build());
        database = client.getDatabase("skitrak");
    }

    public MongoDatabase getDatabase() {
        return database;
    }

    @Override
    public void close() {
        client.close();
    }

    public void logPoolStats() {
        Logger log = Logger.getLogger(MongoDB.class.getName());
        log.info(checkouts.summary());
        try {
            MBeanServer mbs = ManagementFactory.getPlatformMBeanServer();
            for (ObjectName name : mbs.queryNames(
                    new ObjectName("org.mongodb.driver:type=ConnectionPool,*"), null)) {
                log.info("DB_POOL size=" + mbs.getAttribute(name, "Size") + " checkedOut="
                        + mbs.getAttribute(name, "CheckedOutCount")
                        + " max=" + mbs.getAttribute(name, "MaxSize"));
            }
        } catch (JMException e) {
            log.warning("DB pool stats unavailable: " + e.getMessage());
        }
    }

    public static void main(String[] args) {
        try (MongoDB mongo = new MongoDB()) {
            System.out.println(mongo.getDatabase().runCommand(new Document("ping", 1)).toJson());
        }
    }
}
