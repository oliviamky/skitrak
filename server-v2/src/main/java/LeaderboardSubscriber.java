import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import util.TimeMetric;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeoutException;
import java.util.logging.Level;
import java.util.logging.Logger;

public class LeaderboardSubscriber implements AutoCloseable{
    private static final String SERVER_NAME = "leaderboard.server";
    private static final String EXCHANGE_NAME = "leaderboard.fanout";
    private static final String EXCHANGE_TYPE = "fanout";
    private static final String SERVER_ID = System.getProperty("server.id", "1");
    private static final Logger logger = Logger.getLogger(LeaderboardSubscriber.class.getName());
    private final TimeMetric broadcastSubmissionTime = new TimeMetric();
    private final Connection connection;
    private final Channel channel;

    public LeaderboardSubscriber() throws IOException, TimeoutException {
        String queueName = SERVER_NAME + SERVER_ID;
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(System.getProperty("rabbitmq.host", "localhost"));
        factory.setPort(5672);
        factory.setUsername(System.getenv().getOrDefault("RABBITMQ_USER", "guest"));
        factory.setPassword(System.getenv().getOrDefault("RABBITMQ_PASSWORD", "guest"));
        factory.setAutomaticRecoveryEnabled(true);
        factory.setTopologyRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(5000);
        factory.setRequestedHeartbeat(30);
        connection = factory.newConnection();
        channel = connection.createChannel();
        channel.exchangeDeclare(EXCHANGE_NAME,EXCHANGE_TYPE,true);
        channel.queueDeclare(queueName,true,false,false,null);
        channel.queueBind(queueName,EXCHANGE_NAME,"");
        channel.basicQos(1);
        DeliverCallback callback = (consumerTag, delivery) -> {
            String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
            long deliveryTag = delivery.getEnvelope().getDeliveryTag();
            String resortId;
            try {
                JsonObject update = JsonParser.parseString(json).getAsJsonObject();
                if (!update.has("resortID") || update.get("resortID").isJsonNull()
                        || !update.get("resortID").isJsonPrimitive()) {
                    throw new IllegalArgumentException("Missing or invalid resortID");
                }

                resortId = update.get("resortID").getAsString();

                if (resortId.isEmpty() || !update.has("dayID") || update.get("dayID").isJsonNull()
                        || !update.has("leaderboard") || !update.get("leaderboard").isJsonArray()) {
                    throw new IllegalArgumentException("Invalid leaderboard message");
                }
                if (!resortId.matches("^(10|[1-9])$")) {
                    throw new IllegalArgumentException("Invalid resortID: " + resortId);
                }

            } catch (RuntimeException e) {
                logger.log(Level.WARNING, "Invalid leaderboard message; rejecting", e);
                rejectMessage(deliveryTag);
                return;
            }
            try {
                long startNs = System.nanoTime();
                LeaderboardEndpoint.broadcast(resortId, json);
                broadcastSubmissionTime.record(startNs, System.nanoTime());
            } catch (RuntimeException e) {
                logger.log(Level.SEVERE, "Leaderboard broadcast submission failed", e);
                rejectMessage(deliveryTag);
                return;
            }
            try {
                channel.basicAck(deliveryTag, false);
            } catch (IOException | RuntimeException e) {
                logger.log(Level.SEVERE, "Leaderboard ACK failed; delivery state uncertain", e);
            }
        };
        channel.basicConsume(queueName, false, callback, consumerTag -> {});
        logger.info("Subscribed to " + queueName);
    }

    @Override
    public void close() throws Exception {
        channel.close();
        connection.close();
    }

    private void rejectMessage(long deliveryTag) {
        try {
            channel.basicNack(deliveryTag, false, false);
        } catch (IOException | RuntimeException e) {
            logger.log(Level.SEVERE, "Cannot reject leaderboard message; delivery state uncertain", e);
        }
    }

    public static void main(String[] args) throws Exception {
        try (LeaderboardSubscriber subscriber = new LeaderboardSubscriber()) {
            System.out.println("Subscriber running. Press Enter to stop.");
            System.in.read();
        }
    }

}