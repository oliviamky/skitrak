import javax.websocket.*;
import javax.websocket.server.PathParam;
import javax.websocket.server.ServerEndpoint;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.logging.Logger;


@ServerEndpoint("/leaderboard/{resortID}")
public class LeaderboardEndpoint {
    private static final Map<String, Set<Session>> subscribers = new ConcurrentHashMap<>();
    private static final Logger logger = Logger.getLogger(LeaderboardEndpoint.class.getName());

    @OnOpen
    public void onOpen(Session session, @PathParam("resortID") String resortId) {
        subscribers.computeIfAbsent(resortId, key -> ConcurrentHashMap.newKeySet()).add(session);
    }

    @OnClose
    public void onClose(Session session, @PathParam("resortID") String resortId) {
        removeSession(resortId,session);
    }

    @OnError
    public void onError(Session session, Throwable error) {
        logger.log(Level.WARNING, "WebSocket error", error);
        if (session != null) {
            String resortId = session.getPathParameters().get("resortID");
            if (resortId != null) {
                removeSession(resortId,session);
            }
        }
    }

    private static final class Sender {
        final AtomicBoolean sending = new AtomicBoolean();
        final AtomicReference<String> pending = new AtomicReference<>();
    }

    private static final String SENDER_KEY = "leaderboardSender";

    public static void broadcast(String resortId, String json) {
        Set<Session> sessions = subscribers.get(resortId);
        if (sessions == null || sessions.isEmpty()) return;
        for (Session session : sessions) {
            if (!session.isOpen()) {
                removeSession(resortId, session);
                continue;
            }
            Sender sender = (Sender) session.getUserProperties().computeIfAbsent(SENDER_KEY, k -> new Sender());
            sender.pending.set(json);
            drain(resortId, session, sender);
        }
    }

    private static void drain(String resortId, Session session, Sender sender) {
        while (sender.pending.get() != null) {
            if (!sender.sending.compareAndSet(false, true)) return;
            String next = sender.pending.getAndSet(null);
            if (next == null) {
                sender.sending.set(false);
                continue;
            }
            try {
                session.getAsyncRemote().sendText(next, result -> {
                    sender.sending.set(false);
                    if (!result.isOK()) {
                        logger.log(Level.WARNING, "Failed to send leaderboard", result.getException());
                        removeSession(resortId, session);
                        return;
                    }
                    drain(resortId, session, sender);
                });
                return;
            } catch (RuntimeException e) {
                sender.sending.set(false);
                if (!session.isOpen()) {
                    removeSession(resortId, session);
                } else {
                    logger.log(Level.WARNING, "Failed to enqueue WebSocket message", e);
                }
                return;
            }
        }
    }

    private static void removeSession(String resortId, Session session) {
        subscribers.computeIfPresent(resortId, (key, sessions) -> {
            sessions.remove(session);
            return sessions.isEmpty() ? null : sessions;
        });
    }
}