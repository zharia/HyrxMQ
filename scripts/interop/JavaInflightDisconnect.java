import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.GetResponse;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class JavaInflightDisconnect {
    public static void main(String[] args) throws Exception {
        String host = System.getenv().getOrDefault("HYRX_HOST", "127.0.0.1");
        int port = Integer.parseInt(System.getenv().getOrDefault("HYRX_PORT", "5702"));
        String user = System.getenv().getOrDefault("HYRX_USER", "admin");
        String pass = System.getenv().getOrDefault("HYRX_PASS", "");
        String queue = "hyrx.java.inflight." + ProcessHandle.current().pid();
        byte[] body = "java-inflight-unacked-redelivery".getBytes(StandardCharsets.UTF_8);

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setPort(port);
        factory.setUsername(user);
        factory.setPassword(pass);
        factory.setRequestedHeartbeat(2);
        factory.setConnectionTimeout(10000);

        Connection first = factory.newConnection();
        try {
            Channel ch1 = first.createChannel();
            ch1.queueDeclare(queue, false, false, false, null);
            CountDownLatch delivered = new CountDownLatch(1);
            AtomicReference<byte[]> firstBody = new AtomicReference<>();
            ch1.basicConsume(queue, false, new DefaultConsumer(ch1) {
                @Override
                public void handleDelivery(String tag, Envelope envelope,
                                           AMQP.BasicProperties properties, byte[] payload) {
                    firstBody.set(payload);
                    delivered.countDown(); // deliberately do not acknowledge
                }
            });
            ch1.basicPublish("", queue, null, body);
            if (!delivered.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("first unacked delivery timed out");
            }
            if (!java.util.Arrays.equals(firstBody.get(), body)) {
                throw new AssertionError("first delivery body mismatch");
            }
            // abort() tears down the transport without an AMQP close handshake.
            first.abort();
        } finally {
            try { if (first.isOpen()) first.abort(); } catch (Exception ignored) {}
        }

        Thread.sleep(250);
        try (Connection second = factory.newConnection();
             Channel ch2 = second.createChannel()) {
            GetResponse recovered = null;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (recovered == null && System.nanoTime() < deadline) {
                recovered = ch2.basicGet(queue, false);
                if (recovered == null) Thread.sleep(100);
            }
            if (recovered == null) throw new AssertionError("unacked delivery was not requeued");
            if (!java.util.Arrays.equals(recovered.getBody(), body)) {
                throw new AssertionError("redelivered body mismatch");
            }
            if (!recovered.getEnvelope().isRedeliver()) {
                throw new AssertionError("redelivered flag not set");
            }
            ch2.basicAck(recovered.getEnvelope().getDeliveryTag(), false);
            ch2.queueDelete(queue);
        }
        System.out.println("JAVA_INFLIGHT_DISCONNECT=PASS");
        System.out.println("unacked_delivery_requeued=PASS");
        System.out.println("redelivered_flag=PASS");
    }
}
