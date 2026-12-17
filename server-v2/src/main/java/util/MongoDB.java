package util;

import com.mongodb.MongoException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;

import javax.servlet.ServletContext;
import javax.servlet.ServletContextEvent;
import javax.servlet.ServletContextListener;
import javax.servlet.annotation.WebListener;

@WebListener
public class MongoDB implements ServletContextListener {

    private static final String KEY = MongoDB.class.getName();
    private static final String CANDIDATE = KEY + ".candidate";
    private MongoClient client;

    @Override
    public void contextInitialized(ServletContextEvent event) {
        String uri = System.getenv("MONGODB_URI");
        if (uri == null || uri.isBlank()) {
            event.getServletContext().log("MONGODB_URI absent: stats and metrics disabled");
            return;
        }

        client = MongoClients.create(uri);

        MongoDatabase db = client.getDatabase("skitrak");

        event.getServletContext().setAttribute(CANDIDATE, db);
        long start = System.nanoTime();

        try {
            db.runCommand(new Document("ping", 1));
            SwipeBson.requireCompactSchema(db);
            event.getServletContext().setAttribute(KEY, db);

            double elapsedMs =
                    (System.nanoTime() - start) / 1_000_000.0;

            event.getServletContext().log(
                    "MongoDB initialized successfully in "
                            + elapsedMs + " ms");

        } catch (MongoException | IllegalStateException e) {
            event.getServletContext().log(
                    "MongoDB startup ping failed", e);
        }
    }

    public static MongoDatabase database(ServletContext context) {
        MongoDatabase db = (MongoDatabase) context.getAttribute(KEY);
        if (db == null) {
            synchronized (context) {
                db = (MongoDatabase) context.getAttribute(KEY);
                if (db != null) return db;
                db = (MongoDatabase) context.getAttribute(CANDIDATE);
                if (db == null) throw new IllegalStateException("MongoDB not configured");
                MongoDatabase bounded = db.withTimeout(2, java.util.concurrent.TimeUnit.SECONDS);
                bounded.runCommand(new Document("ping", 1));
                SwipeBson.requireCompactSchema(bounded);
                context.setAttribute(KEY, db);
            }
        }
        return db;
    }

    @Override
    public void contextDestroyed(ServletContextEvent event) {
        event.getServletContext().removeAttribute(KEY);
        event.getServletContext().removeAttribute(CANDIDATE);
        if (client != null) {
            client.close();
        }
    }
}