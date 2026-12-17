
import javax.servlet.ServletContextEvent;
import javax.servlet.ServletContextListener;
import javax.servlet.annotation.WebListener;

import java.util.logging.Level;
import java.util.logging.Logger;

@WebListener
public class LeaderboardStartup implements ServletContextListener {
    private static final Logger logger = Logger.getLogger(LeaderboardStartup.class.getName());
    private LeaderboardSubscriber subscriber;

    @Override
    public void contextInitialized(ServletContextEvent event) {
        try {
            subscriber = new LeaderboardSubscriber();
            logger.info("Leaderboard subscriber started");
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Failed to start leaderboard subscriber", e);
            throw new IllegalStateException("Leaderboard subscriber initialization failed", e);
        }
    }

    @Override
    public void contextDestroyed(ServletContextEvent event) {
        if (subscriber != null) {
            try {
                subscriber.close();
                logger.info("Leaderboard subscriber stopped");
            } catch (Exception e) {
                logger.log(Level.WARNING, "Failed to close leaderboard subscriber", e);
            }
        }
    }
}
