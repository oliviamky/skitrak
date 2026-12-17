import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

public class DeadLetterQueue {
    private static final String DEAD_LINE = "skitrak.dl";
    private static final int RESORT_COUNT = 10;

    public static void setup(Channel channel) throws Exception {
        channel.exchangeDeclare(DEAD_LINE, "direct", true);
        for (int i = 1; i <= RESORT_COUNT; i++) {
            String routingKey = "resort." + i;
            String deadLineQueue = routingKey + ".dlq";
            channel.queueDeclare(deadLineQueue, true, false, false, null);
            channel.queueBind(deadLineQueue, DEAD_LINE, routingKey);
            System.out.println("Configured: " + deadLineQueue);
        }
    }

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(System.getProperty("rabbitmq.host", "localhost"));
        factory.setPort(5672);
        factory.setUsername(System.getenv().getOrDefault("RABBITMQ_USER", "guest"));
        factory.setPassword(System.getenv().getOrDefault("RABBITMQ_PASSWORD", "guest"));
        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {
            setup(channel);
        }
        System.out.println("Dead Letter setup completed.");
    }
}
