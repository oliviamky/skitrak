import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import java.util.List;

public class DeadLetterQueue {
    private static final String DEAD_LINE = "skitrak.dl";

    public static void setup(Channel channel) throws Exception {
        setup(channel, RabbitBrokers.resortsOf(0, 1));
    }

    /** Declares the dead-letter exchange and the DLQs of the given resorts on this broker. */
    public static void setup(Channel channel, List<Integer> resorts) throws Exception {
        channel.exchangeDeclare(DEAD_LINE, "direct", true);
        for (int i : resorts) {
            String routingKey = "resort." + i;
            String deadLineQueue = routingKey + ".dlq";
            channel.queueDeclare(deadLineQueue, true, false, false, null);
            channel.queueBind(deadLineQueue, DEAD_LINE, routingKey);
            System.out.println("Configured: " + deadLineQueue);
        }
    }

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setPort(5672);
        factory.setUsername(System.getenv().getOrDefault("RABBITMQ_USER", "guest"));
        factory.setPassword(System.getenv().getOrDefault("RABBITMQ_PASSWORD", "guest"));
        int brokerCount = RabbitBrokers.hosts().size();
        for (int broker = 0; broker < brokerCount; broker++) {
            factory.setHost(RabbitBrokers.hosts().get(broker));
            try (Connection connection = factory.newConnection();
                 Channel channel = connection.createChannel()) {
                setup(channel, RabbitBrokers.resortsOf(broker, brokerCount));
            }
        }
        System.out.println("Dead Letter setup completed.");
    }
}
